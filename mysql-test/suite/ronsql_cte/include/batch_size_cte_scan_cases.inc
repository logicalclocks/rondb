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
# The table below the scanned CTE is read by key in bs-10 to bs-21.  In
# bs-22 to bs-25 the groups of the CTE scan are the key ranges of an
# index scan, INNER or LEFT (RONDB-1124, ronsql_release_plan.md A1, A2): DBSPJ sent
# those ranges only for the groups of the CTE scan's last batch until it
# reported the end of each batch of a CTE scan, and RonSQL refused the
# shape.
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

# bs-13 to bs-18 (RONDB-1124, star_schema_chain_plan.md §4.6): a LEFT
# lookup in the middle of the join below a scan of a CTE, in the main
# query (bs-13 to bs-15) and in a CTE body (bs-16 to bs-18).  The parent
# rows it does not match get their NULL-extended rows from DBSPJ's sweep,
# which must take the CTE scan's batches as they come: a CTE scan
# completes only at its end, and the rows of each batch are released
# before the next.  DBSPJ read the CTE scan's state as a fragment scan's,
# and that worked only for a scan of the first CTE of the statement
# (bs-14 and bs-17 scan the second); it swept a batch only when the LEFT
# lookup was the last to answer (bs-15 and bs-18 have an INNER lookup that
# drops rows before it); and in a CTE body with a CTE scan for root it did
# not sweep at all.  testCteNdbApiOuterJoin Tests 30-37 are the block
# tests.  supplier has the keys 1..50, so an order of a customer above 50
# finds no supplier; o_clerk is NULL for every seventh order.  The
# aggregation reads the CTE scan's column a.n too, also in a
# NULL-extended row.

--echo
--echo === bs-13: scan of a CTE, a LEFT lookup in the middle below it ===

# 85, 80 and 85 orders a status find a supplier and its nation; the
# others get a NULL-extended row for supplier, and so for nation.
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
PK_LOOKUP orders AS o2  <- a
[LEFT JOIN] PK_LOOKUP supplier AS s  <- o2
[LEFT JOIN] PK_LOOKUP nation AS nt  <- s|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey)
SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
       COUNT(s.s_suppkey) AS ms, COUNT(nt.n_nationkey) AS mn,
       SUM(nt.n_regionkey) AS sr
FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
LEFT JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
LEFT JOIN nation AS nt ON nt.n_nationkey = s.s_nationkey
GROUP BY o2.o_orderstatus;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === bs-14: bs-13 with a scan of the statement's second CTE ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a1 AS a1
PK_LOOKUP orders AS o2  <- a1
[LEFT JOIN] PK_LOOKUP supplier AS s  <- o2
[LEFT JOIN] PK_LOOKUP nation AS nt  <- s|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey),
     a1 AS (
  SELECT k, SUM(n) AS n2
  FROM a GROUP BY k)
SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a1.n2) AS an,
       COUNT(s.s_suppkey) AS ms, COUNT(nt.n_nationkey) AS mn,
       SUM(nt.n_regionkey) AS sr
FROM a1 JOIN orders AS o2 ON o2.o_orderkey = a1.k
LEFT JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
LEFT JOIN nation AS nt ON nt.n_nationkey = s.s_nationkey
GROUP BY o2.o_orderstatus;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === bs-15: scan of a CTE, an INNER lookup that drops rows, a LEFT lookup below it ===

# The INNER supplier keeps the 250 orders of the customers 1..50; of
# those, the ones with a NULL clerk get a NULL-extended row for customer
# and nation.  The main query chains customer below supplier.
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[INNER] PK_LOOKUP supplier AS s  <- o2
[LEFT JOIN] PK_LOOKUP customer AS c  <- s
[LEFT JOIN] PK_LOOKUP nation AS nt  <- c|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey)
SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
       COUNT(c.c_custkey) AS mc, COUNT(nt.n_nationkey) AS mn,
       SUM(nt.n_regionkey) AS sr
FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
LEFT JOIN customer AS c ON c.c_custkey = o2.o_clerk
LEFT JOIN nation AS nt ON nt.n_nationkey = c.c_nationkey
GROUP BY o2.o_orderstatus;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === bs-16: CTE body that scans a CTE, a LEFT lookup in the middle below it ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
PK_LOOKUP orders AS o2  <- a
[LEFT JOIN] PK_LOOKUP supplier AS s  <- o2
[LEFT JOIN] PK_LOOKUP nation AS nt  <- s|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey),
     b AS (
  SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
         COUNT(s.s_suppkey) AS ms, COUNT(nt.n_nationkey) AS mn,
         SUM(nt.n_regionkey) AS sr
  FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
  LEFT JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
  LEFT JOIN nation AS nt ON nt.n_nationkey = s.s_nationkey
  GROUP BY o2.o_orderstatus)
SELECT b.st, b.cnt, b.an, b.ms, b.mn, b.sr FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === bs-17: bs-16 with a scan of the statement's second CTE ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a1 AS a1
PK_LOOKUP orders AS o2  <- a1
[LEFT JOIN] PK_LOOKUP supplier AS s  <- o2
[LEFT JOIN] PK_LOOKUP nation AS nt  <- s|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey),
     a1 AS (
  SELECT k, SUM(n) AS n2
  FROM a GROUP BY k),
     b AS (
  SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a1.n2) AS an,
         COUNT(s.s_suppkey) AS ms, COUNT(nt.n_nationkey) AS mn,
         SUM(nt.n_regionkey) AS sr
  FROM a1 JOIN orders AS o2 ON o2.o_orderkey = a1.k
  LEFT JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
  LEFT JOIN nation AS nt ON nt.n_nationkey = s.s_nationkey
  GROUP BY o2.o_orderstatus)
SELECT b.st, b.cnt, b.an, b.ms, b.mn, b.sr FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === bs-18: CTE body that scans a CTE, an INNER lookup that drops rows, a LEFT lookup below it ===

# bs-15 in a CTE body, chained as the main query is: customer, keyed
# from orders, below supplier.  Before RonSQL chained a body with a CTE
# scan for root, supplier and customer were both below orders, and
# DBSPJ ran the INNER supplier first (bs-21 keeps that tree).
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[INNER] PK_LOOKUP supplier AS s  <- o2
[LEFT JOIN] PK_LOOKUP customer AS c  <- s
[LEFT JOIN] PK_LOOKUP nation AS nt  <- c|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey),
     b AS (
  SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
         COUNT(c.c_custkey) AS mc, COUNT(nt.n_nationkey) AS mn,
         SUM(nt.n_regionkey) AS sr
  FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
  JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
  LEFT JOIN customer AS c ON c.c_custkey = o2.o_clerk
  LEFT JOIN nation AS nt ON nt.n_nationkey = c.c_nationkey
  GROUP BY o2.o_orderstatus)
SELECT b.st, b.cnt, b.an, b.mc, b.mn, b.sr FROM b;|
--source suite/ronsql/include/ronsql_check.inc

# bs-19 and bs-20 (RONDB-1124): INNER joins only, so there is no sweep.
# customer, keyed from orders two levels up, is below supplier.  Before
# RonSQL chained a body with a CTE scan for root, the INNER supplier,
# which reads nothing, was beside the path to the aggregation leaf, and
# DBSPJ started customer from the rows of supplier.  DBSPJ gave such a
# lookup a read of its correlation, which brings its rows back to DBSPJ,
# only in the main query (Dbspj::parseDA, aggInnerLookupWithoutReads):
# in the body the rows of supplier were dropped, customer never ran,
# and the CTE had no row, in bs-18 too.  72, 69 and 73 orders a status
# find both a supplier and a customer.

--echo
--echo === bs-19: bs-18 with INNER joins only ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[INNER] PK_LOOKUP supplier AS s  <- o2
[INNER] PK_LOOKUP customer AS c  <- s
[INNER] PK_LOOKUP nation AS nt  <- c|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey),
     b AS (
  SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
         COUNT(c.c_custkey) AS mc, COUNT(nt.n_nationkey) AS mn,
         SUM(nt.n_regionkey) AS sr
  FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
  JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
  JOIN customer AS c ON c.c_custkey = o2.o_clerk
  JOIN nation AS nt ON nt.n_nationkey = c.c_nationkey
  GROUP BY o2.o_orderstatus)
SELECT b.st, b.cnt, b.an, b.mc, b.mn, b.sr FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === bs-20: CTE body that scans a CTE, the INNER aggregation leaf below an INNER lookup ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[INNER] PK_LOOKUP supplier AS s  <- o2
[INNER] PK_LOOKUP customer AS c  <- s|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey),
     b AS (
  SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
         COUNT(c.c_custkey) AS mc
  FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
  JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
  JOIN customer AS c ON c.c_custkey = o2.o_clerk
  GROUP BY o2.o_orderstatus)
SELECT b.st, b.cnt, b.an, b.mc FROM b;|
--source suite/ronsql/include/ronsql_check.inc

# bs-21 (RONDB-1124): the tree bs-18 had before RonSQL chained a body
# with a CTE scan for root: an INNER lookup that reads nothing beside the
# path to the aggregation leaf, and a LEFT lookup that DBSPJ starts from
# its rows (Dbspj::parseDA, aggInnerLookupWithoutReads, in a CTE body).
# customer is written before supplier, and supplier cannot move below
# the LEFT customer, so it stays below orders.  The join is bs-18's, and
# so are the rows.

--echo
--echo === bs-21: CTE body that scans a CTE, an INNER lookup beside a LEFT lookup written before it ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[LEFT JOIN] PK_LOOKUP customer AS c  <- o2
[INNER] PK_LOOKUP supplier AS s  <- o2
[LEFT JOIN] PK_LOOKUP nation AS nt  <- c|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey),
     b AS (
  SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
         COUNT(c.c_custkey) AS mc, COUNT(nt.n_nationkey) AS mn,
         SUM(nt.n_regionkey) AS sr
  FROM a JOIN orders AS o2 ON o2.o_orderkey = a.k
  LEFT JOIN customer AS c ON c.c_custkey = o2.o_clerk
  JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
  LEFT JOIN nation AS nt ON nt.n_nationkey = c.c_nationkey
  GROUP BY o2.o_orderstatus)
SELECT b.st, b.cnt, b.an, b.mc, b.mn, b.sr FROM b;|
--source suite/ronsql/include/ronsql_check.inc

# bs-22 and bs-23 (RONDB-1124 A2): each group of the CTE, one per order,
# is the key range of an index scan of orders on idx_o_custkey, which
# finds the 5 orders of its customer.

--echo
--echo === bs-22: scan of a CTE, a table read by an index scan below it ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[INNER] INDEX_SCAN orders AS o2  <- a|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, o.o_custkey AS ck, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey, o.o_custkey)
SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
       SUM(a.k) AS ak
FROM a JOIN orders AS o2 ON o2.o_custkey = a.ck
GROUP BY o2.o_orderstatus;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === bs-23: CTE body that scans a CTE, a table read by an index scan below it ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[INNER] INDEX_SCAN orders AS o2  <- a|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, o.o_custkey AS ck, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey, o.o_custkey),
     b AS (
  SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
         SUM(a.k) AS ak
  FROM a JOIN orders AS o2 ON o2.o_custkey = a.ck
  GROUP BY o2.o_orderstatus)
SELECT b.st, b.cnt, b.an, b.ak FROM b;|
--source suite/ronsql/include/ronsql_check.inc

# bs-24 and bs-25 (RONDB-1124 A3): each group of the CTE is the key range
# of a LEFT index scan of orders on idx_o_clerk.  Only the customers
# 1..40 are clerks, so the groups of the orders of the other customers
# get a NULL-extended row, which DBSPJ makes at the end of each batch of
# the CTE scan.

--echo
--echo === bs-24: scan of a CTE, a LEFT index scan below it ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[LEFT JOIN] INDEX_SCAN orders AS o2  <- a|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, o.o_custkey AS ck, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey, o.o_custkey)
SELECT COUNT(*) AS cnt, COUNT(o2.o_orderkey) AS mo, SUM(a.k) AS ak
FROM a LEFT JOIN orders AS o2 ON o2.o_clerk = a.ck;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === bs-25: CTE body that scans a CTE, a LEFT index scan below it ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[LEFT JOIN] INDEX_SCAN orders AS o2  <- a|
let $QUERY=
WITH a AS (
  SELECT o.o_orderkey AS k, o.o_custkey AS ck, COUNT(*) AS n
  FROM orders AS o
  GROUP BY o.o_orderkey, o.o_custkey),
     b AS (
  SELECT COUNT(*) AS cnt, COUNT(o2.o_orderkey) AS mo, SUM(a.k) AS ak
  FROM a LEFT JOIN orders AS o2 ON o2.o_clerk = a.ck)
SELECT b.cnt, b.mo, b.ak FROM b;|
--source suite/ronsql/include/ronsql_check.inc

DELIMITER ;|
