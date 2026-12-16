# body_cte_scan_index.inc — an index scan below a CTE scan (RONDB-1124,
# pushdown_join_aggregation/ronsql_release_plan.md A1 and A2),
# data-driven suite.
#
# A table joined below a scanned CTE on columns that are not its primary
# key or a unique key is read by an ordered index scan for each CTE row.
# DBSPJ ran that scan only for the CTE rows of the CTE scan's last batch:
# a CTE scan reported only the end of its last batch, and the ranges the
# index scan collected for the other batches were released unsent
# (RONDB-1121 F18: 229 of 400 groups).  RonSQL refused the shape.  Since
# DBSPJ reports the end of each batch of a CTE scan (26.10.2), RonSQL
# runs an index scan below a CTE scan, INNER (A2) or LEFT (A3).
#
# The CTEs scanned have 25 to 1500 groups, so their scans take several
# batches on every topology.  Every statement is compared with MySQL;
# the EXPLAIN greps pin the plan from the first record.
#
#   cx-1   a CTE of 300 groups, an index scan below its scan, one group.
#   cx-2   a CTE of 1500 groups, grouped by a column of the index scan.
#   cx-3   grouped by a column of the scanned CTE.
#   cx-4   cx-1's join in the body of a CTE.
#   cx-5   projection: the rows of the index scan.
#   cx-6   projection with ORDER BY and LIMIT over 300 groups.
#   cx-7   the I.16 rewrite of a partial CTE key: the demoted root read by
#          index (F18).
#   cx-8   an index scan below a lookup below the CTE scan.
#   cx-9   a VARCHAR key.
#   cx-10  a DATE key, a CTE of 1000 groups.
#   cx-11  NULL keys: the CTE's NULL group finds no row.
#   cx-12  lookups below the index scan.
#   cx-13  LEFT (A3): NULL-extended rows for the CTE rows without a match.
#   cx-14  cx-13 in the body of a CTE, grouped by a column of the CTE.
#   cx-15  refused: LEFT JOIN ... WHERE o.col IS NULL, a table on the right.
#   cx-16  LEFT projection: the NULL-extended row to the client.
#   cx-17  a LEFT index scan in the middle, a LEFT lookup below it.

--source include/have_ndb.inc
--disable_warnings
call mtr.add_suppression("Schema dist coordinator detected timeout");
call mtr.add_suppression("Participant timeout");
--enable_warnings
--let $strict_diff=yes
--source suite/ronsql_cte/include/cte_schema.inc
--source suite/ronsql_cte/include/cte_data.inc

DELIMITER |;

--echo
--echo === cx-1: a CTE of 300 groups, an index scan below its scan, one group ===
# pc has a group for each of the 300 customers, 5 orders each; o reads
# the orders of each by idx_o_custkey.
let $explain_greps=
[ROOT] CTE_SCAN CTE:pc AS pc
[INNER] INDEX_SCAN orders AS o  <- pc|
let $QUERY=
WITH pc AS (SELECT o_custkey AS k, COUNT(*) AS cnt
            FROM orders GROUP BY o_custkey)
SELECT COUNT(*) AS n, SUM(o.o_orderkey) AS so, SUM(pc.cnt) AS sc
FROM pc JOIN orders AS o ON o.o_custkey = pc.k;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-2: a CTE of 1500 groups, the index scan grouped by its own column ===
# oc has a group for each order; o2 reads the 5 orders of its customer.
let $explain_greps=
[ROOT] CTE_SCAN CTE:oc AS oc
[INNER] INDEX_SCAN orders AS o2  <- oc|
let $QUERY=
WITH oc AS (SELECT o_orderkey AS k, o_custkey AS ck, COUNT(*) AS n
            FROM orders GROUP BY o_orderkey, o_custkey)
SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(oc.k) AS sk,
       SUM(o2.o_shippriority) AS sp
FROM oc JOIN orders AS o2 ON o2.o_custkey = oc.ck
GROUP BY o2.o_orderstatus;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-3: grouped by a column of the scanned CTE ===
# ns has a group for each of the 25 nations, 12 customers each; c2 reads
# them by idx_c_nationkey, and the aggregation groups by the CTE's key.
let $explain_greps=
[ROOT] CTE_SCAN CTE:ns AS ns
[INNER] INDEX_SCAN customer AS c2  <- ns|
let $QUERY=
WITH ns AS (SELECT c_nationkey AS nk, COUNT(*) AS cc
            FROM customer GROUP BY c_nationkey)
SELECT ns.nk, COUNT(*) AS cnt, SUM(ns.cc) AS scc, SUM(c2.c_custkey) AS sck
FROM ns JOIN customer AS c2 ON c2.c_nationkey = ns.nk
GROUP BY ns.nk;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-4: the same in the body of a CTE ===
# The body of b scans pc and reads the orders of each group by index.
let $explain_greps=
[ROOT] CTE_SCAN CTE:pc AS pc
[INNER] INDEX_SCAN orders AS o  <- pc|
let $QUERY=
WITH pc AS (SELECT o_custkey AS k, COUNT(*) AS cnt
            FROM orders GROUP BY o_custkey),
     b AS (SELECT o.o_orderstatus AS st, COUNT(*) AS n, SUM(pc.cnt) AS sc,
                  SUM(o.o_orderkey) AS so
           FROM pc JOIN orders AS o ON o.o_custkey = pc.k
           GROUP BY o.o_orderstatus)
SELECT b.st, b.n, b.sc, b.so FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-5: projection: the rows of the index scan below the CTE scan ===
# Three groups, the 5 orders of each.
let $explain_greps=
[ROOT] CTE_SCAN CTE:pc AS pc
[INNER] INDEX_SCAN orders AS o  <- pc|
let $QUERY=
WITH pc AS (SELECT o_custkey AS k, COUNT(*) AS cnt
            FROM orders WHERE o_custkey <= 3 GROUP BY o_custkey)
SELECT pc.k, o.o_orderkey, pc.cnt
FROM pc JOIN orders AS o ON o.o_custkey = pc.k;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-6: projection with ORDER BY and LIMIT over 300 groups ===
# Every group is read and sorted on the client; the first 10 orders.
let $explain_greps=
[ROOT] CTE_SCAN CTE:pc AS pc
[INNER] INDEX_SCAN orders AS o  <- pc|
let $QUERY=
WITH pc AS (SELECT o_custkey AS k, COUNT(*) AS cnt
            FROM orders GROUP BY o_custkey)
SELECT o.o_orderkey, pc.k, pc.cnt
FROM pc JOIN orders AS o ON o.o_custkey = pc.k
ORDER BY o.o_orderkey LIMIT 10;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-7: the I.16 rewrite: a partial CTE key, the demoted root read by index ===
# pairs groups by customer and date; the join binds the customer only, so
# pairs becomes the root, scanned, and o, demoted below it, is read by
# idx_o_custkey (RONDB-1121 F18).
let $explain_greps=
[ROOT] CTE_SCAN CTE:pairs AS pairs
[INNER] INDEX_SCAN orders AS o  <- pairs|
let $QUERY=
WITH pairs AS (SELECT o_custkey AS k, o_orderdate AS d, COUNT(*) AS cnt
               FROM orders GROUP BY o_custkey, o_orderdate)
SELECT o.o_orderstatus AS st, COUNT(*) AS n, SUM(pairs.cnt) AS sc
FROM orders AS o
JOIN pairs ON pairs.k = o.o_custkey
GROUP BY o.o_orderstatus;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-8: an index scan below a lookup below the CTE scan ===
# c is looked up by key for each group; s, keyed from c, is read by
# idx_s_nationkey, 2 suppliers a nation.
let $explain_greps=
[ROOT] CTE_SCAN CTE:pc AS pc
[INNER] PK_LOOKUP customer AS c  <- pc
[INNER] INDEX_SCAN supplier AS s  <- c|
let $QUERY=
WITH pc AS (SELECT o_custkey AS k, COUNT(*) AS cnt
            FROM orders GROUP BY o_custkey)
SELECT c.c_mktsegment AS seg, COUNT(*) AS n, SUM(s.s_suppkey) AS ss,
       SUM(pc.cnt) AS sc
FROM pc
JOIN customer AS c ON c.c_custkey = pc.k
JOIN supplier AS s ON s.s_nationkey = c.c_nationkey
GROUP BY c.c_mktsegment;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-9: a string key: the bound of the index scan is a VARCHAR of the CTE ===
# ms has a group for each market segment, 60 customers each.
let $explain_greps=
[ROOT] CTE_SCAN CTE:ms AS ms
[INNER] INDEX_SCAN customer AS c2  <- ms|
let $QUERY=
WITH ms AS (SELECT c_mktsegment AS seg, COUNT(*) AS cc
            FROM customer GROUP BY c_mktsegment)
SELECT ms.seg, COUNT(*) AS n, SUM(c2.c_custkey) AS sck, SUM(ms.cc) AS scc
FROM ms JOIN customer AS c2 ON c2.c_mktsegment = ms.seg
GROUP BY ms.seg;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-10: a DATE key over a CTE of 1000 groups ===
# od has a group for each of the 1000 order dates, one or two orders
# each; o2 reads them by idx_o_orderdate.
let $explain_greps=
[ROOT] CTE_SCAN CTE:od AS od
[INNER] INDEX_SCAN orders AS o2  <- od|
let $QUERY=
WITH od AS (SELECT o_orderdate AS d, COUNT(*) AS cnt
            FROM orders GROUP BY o_orderdate)
SELECT COUNT(*) AS n, SUM(od.cnt) AS sc, SUM(o2.o_orderkey) AS so
FROM od JOIN orders AS o2 ON o2.o_orderdate = od.d;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-11: NULL keys: the CTE's NULL group finds no row ===
# cl has a group for each clerk and one for the orders without one; the
# NULL group finds no order by idx_o_clerk.
let $explain_greps=
[ROOT] CTE_SCAN CTE:cl AS cl
[INNER] INDEX_SCAN orders AS o2  <- cl|
let $QUERY=
WITH cl AS (SELECT o_clerk AS c, COUNT(*) AS cnt
            FROM orders GROUP BY o_clerk)
SELECT COUNT(*) AS n, SUM(cl.cnt) AS sc, SUM(o2.o_orderkey) AS so
FROM cl JOIN orders AS o2 ON o2.o_clerk = cl.c;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-12: lookups below the index scan ===
# o is read by index for each group; c, keyed from o.o_clerk, drops the
# orders without a clerk, and nt below it gives the region.
let $explain_greps=
[ROOT] CTE_SCAN CTE:pc AS pc
[INNER] INDEX_SCAN orders AS o  <- pc
[INNER] PK_LOOKUP customer AS c  <- o
[INNER] PK_LOOKUP nation AS nt  <- c|
let $QUERY=
WITH pc AS (SELECT o_custkey AS k, COUNT(*) AS cnt
            FROM orders GROUP BY o_custkey)
SELECT nt.n_regionkey AS rk, COUNT(*) AS n, SUM(o.o_orderkey) AS so,
       SUM(pc.cnt) AS sc
FROM pc
JOIN orders AS o ON o.o_custkey = pc.k
JOIN customer AS c ON c.c_custkey = o.o_clerk
JOIN nation AS nt ON nt.n_nationkey = c.c_nationkey
GROUP BY nt.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-13: LEFT: an index scan below the CTE scan, NULL-extended rows ===
# cc has a group for each of the 300 customers; o reads the orders whose
# clerk is the customer by idx_o_clerk.  Only the customers 1..40 are
# clerks, so the other 260 groups get a NULL-extended row (A3).
let $explain_greps=
[ROOT] CTE_SCAN CTE:cc AS cc
[LEFT JOIN] INDEX_SCAN orders AS o  <- cc|
let $QUERY=
WITH cc AS (SELECT c_custkey AS k, COUNT(*) AS cnt
            FROM customer GROUP BY c_custkey)
SELECT COUNT(*) AS n, COUNT(o.o_orderkey) AS nord, SUM(o.o_orderkey) AS so,
       SUM(cc.cnt) AS sc
FROM cc LEFT JOIN orders AS o ON o.o_clerk = cc.k;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-14: LEFT in the body of a CTE, grouped by a column of the CTE ===
# As cx-13, in the body of b, grouped by the nation of the customer.
let $explain_greps=
[ROOT] CTE_SCAN CTE:cn AS cn
[LEFT JOIN] INDEX_SCAN orders AS o  <- cn|
let $QUERY=
WITH cn AS (SELECT c_custkey AS k, c_nationkey AS nk, COUNT(*) AS cnt
            FROM customer GROUP BY c_custkey, c_nationkey),
     b AS (SELECT cn.nk AS nk, COUNT(*) AS n, COUNT(o.o_orderkey) AS nord,
                  SUM(o.o_orderkey) AS so
           FROM cn LEFT JOIN orders AS o ON o.o_clerk = cn.k
           GROUP BY cn.nk)
SELECT b.nk, b.n, b.nord, b.so FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-15 (rejection): LEFT JOIN ... WHERE o.col IS NULL, a table below the CTE scan ===
# LEFT JOIN ... WHERE ... IS NULL becomes an anti join only with a CTE on
# the right side (Phase K, is_anti_join_promotable).  With a table there
# RonSQL refuses it, below a CTE scan as in ronsql_left_join_where lj-r1.
# NOT EXISTS becomes an anti join only in a statement without WITH and
# joins (exists_as_join), so no statement runs an anti index scan below a
# CTE scan.
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH cc AS (SELECT c_custkey AS k, COUNT(*) AS cnt FROM customer GROUP BY c_custkey) SELECT COUNT(*) AS n, SUM(cc.k) AS sk FROM cc LEFT JOIN orders AS o ON o.o_clerk = cc.k WHERE o.o_orderkey IS NULL;' 2>&1

--echo
--echo === cx-16: LEFT projection: the NULL-extended row comes to the client ===
# The customers 40 and 41: the orders of clerk 40, and a NULL-extended
# row for 41, who is no clerk.
let $explain_greps=
[ROOT] CTE_SCAN CTE:cc AS cc
[LEFT JOIN] INDEX_SCAN orders AS o  <- cc|
let $QUERY=
WITH cc AS (SELECT c_custkey AS k, COUNT(*) AS cnt
            FROM customer WHERE c_custkey >= 40 AND c_custkey <= 41
            GROUP BY c_custkey)
SELECT cc.k, o.o_orderkey
FROM cc LEFT JOIN orders AS o ON o.o_clerk = cc.k;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === cx-17: a LEFT index scan in the middle, a LEFT lookup below it ===
# c2, keyed from o, finds a customer for every order; the 260 groups
# without an order get one NULL-extended row, for o and c2 alike.
let $explain_greps=
[ROOT] CTE_SCAN CTE:cc AS cc
[LEFT JOIN] INDEX_SCAN orders AS o  <- cc
[LEFT JOIN] PK_LOOKUP customer AS c2  <- o|
let $QUERY=
WITH cc AS (SELECT c_custkey AS k, COUNT(*) AS cnt
            FROM customer GROUP BY c_custkey)
SELECT COUNT(*) AS n, COUNT(o.o_orderkey) AS nord, COUNT(c2.c_custkey) AS nc,
       SUM(c2.c_nationkey) AS snk
FROM cc
LEFT JOIN orders AS o ON o.o_clerk = cc.k
LEFT JOIN customer AS c2 ON c2.c_custkey = o.o_custkey;|
--source suite/ronsql/include/ronsql_check.inc

DELIMITER ;|

--source suite/ronsql_cte/include/cte_drop.inc
