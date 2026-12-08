# body_subquery_cte.inc — a comparison with a scalar subquery that reads
# a CTE (RONDB-1124), data-driven CTE suite.
#
# A subquery of the WHERE runs before the statement, as a statement of its
# own without the WITH list, so one that reads a CTE was refused ("A
# subquery cannot read the CTE ...").  In the shape of TPC-H Q11,
#
#   WITH a AS (...)
#   SELECT ... FROM a WHERE a.v > (SELECT SUM(v) FROM a) * 0.0001
#
# the subquery now becomes a CTE of its own at the end of the WITH list
# (RonSQLPreparer::rewrite_cte_scalar_subqueries).  The data nodes hand its
# result to the filter of the scan of a: the DBLQH that owns the CTE sends
# it to DBTC with JOIN_AGG_COMPLETE_CONF, DBTC sends it on to every DBSPJ
# with the READY signals, and DBSPJ appends it to the AttrInfo of the scan
# (NdbQueryOptions::setCteScanLinkedCte).  The join of a runs once.
#
# Accepted: the first table of the main FROM is a CTE with a GROUP BY that
# is scanned; the subquery is one side of a comparison that is a top-level
# AND term of the main WHERE, alone or with a numeric constant by + - * /;
# the other side is an output column of that CTE; the subquery reads one
# CTE, has one aggregate and no GROUP BY; it is the only such subquery.
# Tables read by key may be joined below the scanned CTE (TPC-H Q15, with
# its CTE first in FROM).
#
#   sq-01  Q11's shape: v > SUM * constant
#   sq-02  >= MAX, = MIN, <> MIN (the subquery alone)
#   sq-03  <= SUM / constant
#   sq-04  the subquery on the left side
#   sq-05  subquery - constant, constant - subquery, constant * subquery,
#          subquery + constant
#   sq-06  a subquery over another CTE than the scanned one
#   sq-07  a subquery over a CTE without groups: SUM is NULL, COUNT is 0
#   sq-08  the main query aggregates the rows that pass
#   sq-09  with ORDER BY
#   sq-10  a subquery with a WHERE of its own
#   sq-11  a table read by primary key below the scanned CTE: v = MAX; a
#          limit that many groups pass, sorted by a column of that table;
#          groups that pass and have no row in that table
#   sq-12  aliases on the CTE, in the main FROM and in the subquery
#   sq-13  TPC-H Q15 on this schema
#   sq-P1 .. sq-P6  what stays refused
#
# a has 300 groups: k = 1 .. 300, v = 66.85 * k + 40110, n = 5.  SUM(v) is
# 15051277.50.  v is a DOUBLE where MySQL computes a DECIMAL, and the
# limit SUM * constant is computed in DOUBLE: every limit below is several
# units away from the nearest v.
#
# sq-13: lineitem has 273 rows shipped in the first quarter of 1996, for
# all 50 suppliers.  Supplier 47 has the largest revenue, 3000649.68; the
# next one has 2971838.52.  Some of the others tie, the largest does not.
# The discount is an integer (100 - l_quantity) so that the revenue is
# exact and prints as MySQL's.
#
# Every statement is strict-diffed against MySQL.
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
--echo
--echo === sq-01: Q11's shape, v > SUM * constant (groups 166 .. 300) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v > (SELECT SUM(v) FROM a) * 0.0034;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v > (SELECT SUM(v) FROM a) * 0.0034|

--echo
--echo === sq-02a: v >= MAX (the last group) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v >= (SELECT MAX(v) FROM a);|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v >= (SELECT MAX(v) FROM a)|

--echo
--echo === sq-02b: v = MIN (the first group) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v = (SELECT MIN(v) FROM a);|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v = (SELECT MIN(v) FROM a)|

--echo
--echo === sq-02c: v <> MIN, with another condition ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v <> (SELECT MIN(v) FROM a) AND a.k < 4;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v <> (SELECT MIN(v) FROM a) AND a.k < 4|

--echo
--echo === sq-03: v <= SUM / constant (groups 1 .. 150) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v <= (SELECT SUM(v) FROM a) / 300;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v <= (SELECT SUM(v) FROM a) / 300|

--echo
--echo === sq-04: the subquery on the left side ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE (SELECT SUM(v) FROM a) * 0.0034 < a.v AND a.k < 170;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE (SELECT SUM(v) FROM a) * 0.0034 < a.v AND a.k < 170|

--echo
--echo === sq-05a: subquery - constant ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n < (SELECT COUNT(*) FROM a) - 294 AND a.k <= 3;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n < (SELECT COUNT(*) FROM a) - 294 AND a.k <= 3|

--echo
--echo === sq-05b: constant - subquery (no group passes) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n > 306 - (SELECT COUNT(*) FROM a);|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n > 306 - (SELECT COUNT(*) FROM a)|

--echo
--echo === sq-05c: constant * subquery ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n < 2 * (SELECT MIN(n) FROM a) AND a.k <= 2;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n < 2 * (SELECT MIN(n) FROM a) AND a.k <= 2|

--echo
--echo === sq-05d: subquery + constant ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n < (SELECT MIN(n) FROM a) + 0.5 AND a.k <= 2;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n < (SELECT MIN(n) FROM a) + 0.5 AND a.k <= 2|

--echo
--echo === sq-06: a subquery over another CTE than the scanned one ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, COUNT(*) AS n
  FROM orders WHERE o_orderkey <= 600 GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n > (SELECT MAX(n) FROM b) AND a.k < 5;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, COUNT(*) AS n
  FROM orders WHERE o_orderkey <= 600 GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n > (SELECT MAX(n) FROM b) AND a.k < 5|

--echo
--echo === sq-07a: SUM over a CTE without groups is NULL: no row ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey),
     e AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v
  FROM orders WHERE o_orderkey > 100000 GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v > (SELECT SUM(v) FROM e);|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey),
     e AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v
  FROM orders WHERE o_orderkey > 100000 GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v > (SELECT SUM(v) FROM e)|

--echo
--echo === sq-07b: COUNT over a CTE without groups is 0 ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey),
     e AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v
  FROM orders WHERE o_orderkey > 100000 GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n > (SELECT COUNT(*) FROM e) AND a.k < 3;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey),
     e AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v
  FROM orders WHERE o_orderkey > 100000 GROUP BY o_custkey)
SELECT a.k, a.n FROM a
WHERE a.n > (SELECT COUNT(*) FROM e) AND a.k < 3|

--echo
--echo === sq-08: the main query aggregates the groups that pass ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT COUNT(*), SUM(a.n), MAX(a.k) FROM a
WHERE a.v > (SELECT SUM(v) FROM a) * 0.0034;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT COUNT(*), SUM(a.n), MAX(a.k) FROM a
WHERE a.v > (SELECT SUM(v) FROM a) * 0.0034|

--echo
--echo === sq-09: with ORDER BY (groups 279 .. 300, the largest first) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v > (SELECT SUM(v) FROM a) * 0.0039
ORDER BY a.v DESC;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v > (SELECT SUM(v) FROM a) * 0.0039
ORDER BY a.v DESC|

--echo
--echo === sq-10: a subquery with a WHERE of its own (groups 157 .. 300) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v > (SELECT SUM(v) FROM a WHERE k <= 10) / 8;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v FROM a
WHERE a.v > (SELECT SUM(v) FROM a WHERE k <= 10) / 8|

--echo
--echo === sq-11a: a table read by primary key below the scanned CTE, v = MAX (group 300) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT c.c_custkey, c.c_nationkey, c.c_mktsegment, a.v
FROM a
JOIN customer AS c ON c.c_custkey = a.k
WHERE a.v = (SELECT MAX(v) FROM a);|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT c.c_custkey, c.c_nationkey, c.c_mktsegment, a.v
FROM a
JOIN customer AS c ON c.c_custkey = a.k
WHERE a.v = (SELECT MAX(v) FROM a)|

--echo
--echo === sq-11b: the same join, groups 166 .. 300, sorted by a column of the joined table ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT c.c_custkey, c.c_mktsegment, a.v
FROM a
JOIN customer AS c ON c.c_custkey = a.k
WHERE a.v > (SELECT SUM(v) FROM a) * 0.0034
ORDER BY c.c_custkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT c.c_custkey, c.c_mktsegment, a.v
FROM a
JOIN customer AS c ON c.c_custkey = a.k
WHERE a.v > (SELECT SUM(v) FROM a) * 0.0034
ORDER BY c.c_custkey|

--echo
--echo === sq-11c: groups 1 .. 52 pass, the joined table has rows for 1 .. 50 ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT s.s_suppkey, s.s_nationkey, a.v
FROM a
JOIN supplier AS s ON s.s_suppkey = a.k
WHERE a.v < (SELECT SUM(v) FROM a) * 0.002898;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT s.s_suppkey, s.s_nationkey, a.v
FROM a
JOIN supplier AS s ON s.s_suppkey = a.k
WHERE a.v < (SELECT SUM(v) FROM a) * 0.002898|

--echo
--echo === sq-12: aliases on the CTE, in the main FROM and in the subquery (groups 166 .. 300) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT r.k, r.v FROM a AS r
WHERE r.v > (SELECT SUM(r2.v) FROM a AS r2) * 0.0034;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n
  FROM orders GROUP BY o_custkey)
SELECT r.k, r.v FROM a AS r
WHERE r.v > (SELECT SUM(r2.v) FROM a AS r2) * 0.0034|

DELIMITER ;|

# The DATE literals are single-quoted: the statement goes through the
# QUERY_FILE path.
--echo
--echo === sq-13: TPC-H Q15 on this schema (supplier 47 has the largest revenue) ===
--let QUERY_FILE=$MYSQL_TMP_DIR/q_sq_13.sql
--write_file $QUERY_FILE
WITH revenue0 AS (
  SELECT l.l_suppkey AS supplier_no,
         SUM(l.l_extendedprice * (100 - l.l_quantity)) AS total_revenue
  FROM lineitem AS l
  WHERE l.l_shipdate >= DATE '1996-01-01'
    AND l.l_shipdate < DATE '1996-01-01' + INTERVAL '3' MONTH
  GROUP BY l.l_suppkey)
SELECT s.s_suppkey, s.s_nationkey, s.s_acctbal, r.total_revenue
FROM revenue0 AS r
JOIN supplier AS s ON s.s_suppkey = r.supplier_no
WHERE r.total_revenue = (SELECT MAX(r2.total_revenue) FROM revenue0 AS r2)
ORDER BY s.s_suppkey;
EOF
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH revenue0 AS (
  SELECT l.l_suppkey AS supplier_no,
         SUM(l.l_extendedprice * (100 - l.l_quantity)) AS total_revenue
  FROM lineitem AS l
  WHERE l.l_shipdate >= DATE '1996-01-01'
    AND l.l_shipdate < DATE '1996-01-01' + INTERVAL '3' MONTH
  GROUP BY l.l_suppkey)
SELECT s.s_suppkey, s.s_nationkey, s.s_acctbal, r.total_revenue
FROM revenue0 AS r
JOIN supplier AS s ON s.s_suppkey = r.supplier_no
WHERE r.total_revenue = (SELECT MAX(r2.total_revenue) FROM revenue0 AS r2)
ORDER BY s.s_suppkey;

--echo
--echo === sq-P1 (rejection): two subqueries that read a CTE ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n FROM orders GROUP BY o_custkey) SELECT a.k FROM a WHERE a.v > (SELECT MIN(v) FROM a) AND a.v < (SELECT MAX(v) FROM a);' 2>&1

--echo
--echo === sq-P2 (rejection): an IN subquery that reads a CTE ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n FROM orders GROUP BY o_custkey) SELECT a.k FROM a WHERE a.k IN (SELECT k FROM a);' 2>&1

--echo
--echo === sq-P3 (rejection): two operations on the subquery ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n FROM orders GROUP BY o_custkey) SELECT a.k FROM a WHERE a.v > (SELECT SUM(v) FROM a) * 0.5 + 1;' 2>&1

--echo
--echo === sq-P4 (rejection): an expression on the column side ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n FROM orders GROUP BY o_custkey) SELECT a.k FROM a WHERE a.v * 2 > (SELECT SUM(v) FROM a);' 2>&1

--echo
--echo === sq-P5 (rejection): the subquery below an OR ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, SUM(o_totalprice) AS v, COUNT(*) AS n FROM orders GROUP BY o_custkey) SELECT a.k FROM a WHERE a.k = 1 OR a.v > (SELECT MAX(v) FROM a);' 2>&1

--echo
--echo === sq-P6 (rejection): the first table is a CTE without GROUP BY ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH s AS (SELECT SUM(o_totalprice) AS v, COUNT(*) AS n FROM orders) SELECT s.v FROM s WHERE s.n > (SELECT MIN(n) FROM s);' 2>&1

--source suite/ronsql_cte/include/cte_drop.inc
