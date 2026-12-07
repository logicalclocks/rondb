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
#   sq-P1 .. sq-P6  what stays refused
#
# a has 300 groups: k = 1 .. 300, v = 66.85 * k + 40110, n = 5.  SUM(v) is
# 15051277.50.  v is a DOUBLE where MySQL computes a DECIMAL, and the
# limit SUM * constant is computed in DOUBLE: every limit below is several
# units away from the nearest v.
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

DELIMITER ;|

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
