# body_cte_scan_linked_string.inc — a string column that a CTE joined
# below takes from a scanned CTE (RONDB-1124), data-driven CTE suite.
#
# Written as a probe for a suspected defect, which the first run refuted
# (2026-12-08: both statements return MySQL's rows).  DBSPJ tags each
# column that a CTE lookup takes from the row of a scanned CTE above it
# with the type of a virtual column
# (Dbspj::appendCteAttrinfoWithVirtMeta), and the code read as if it
# used the column's place among the columns the lookup takes as the
# number of the virtual column.  A typed load takes its type from the
# instruction; a GROUP BY column takes it from the tag, so a wrong tag
# would show there.
#
# The outputs of a CTE are its GROUP BY columns in GROUP BY order and
# then its aggregates, so the string can only change place among the
# GROUP BY columns:
#
#   sl-01  the string is the first output of the scanned CTE, the key of
#          the lookup the second
#   sl-02  the key is the first output, the string the second
#
# In both the lookup takes the key and, for the GROUP BY of the main
# query, the string.  If the place among the columns taken were used as
# the number of the virtual column, one of the two statements would
# group by a string that carries the tag of the INT key.  Both return
# the five market segments with 60 customers and 300 orders each.  The
# test stays as a check of that tag.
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
--echo === sl-01: GROUP BY a string output of the scanned CTE, the string first, the key second ===
let $QUERY=
WITH a AS (
  SELECT c_mktsegment AS seg, c_custkey AS k, COUNT(*) AS n
  FROM customer GROUP BY c_mktsegment, c_custkey),
     b AS (
  SELECT o_custkey AS k, COUNT(*) AS cnt
  FROM orders GROUP BY o_custkey)
SELECT a.seg, COUNT(*), SUM(b.cnt)
FROM a JOIN b ON b.k = a.k
GROUP BY a.seg;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT c_mktsegment AS seg, c_custkey AS k, COUNT(*) AS n
  FROM customer GROUP BY c_mktsegment, c_custkey),
     b AS (
  SELECT o_custkey AS k, COUNT(*) AS cnt
  FROM orders GROUP BY o_custkey)
SELECT a.seg, COUNT(*), SUM(b.cnt)
FROM a JOIN b ON b.k = a.k
GROUP BY a.seg|

--echo
--echo === sl-02: the same, the key first, the string second ===
let $QUERY=
WITH a AS (
  SELECT c_custkey AS k, c_mktsegment AS seg, COUNT(*) AS n
  FROM customer GROUP BY c_custkey, c_mktsegment),
     b AS (
  SELECT o_custkey AS k, COUNT(*) AS cnt
  FROM orders GROUP BY o_custkey)
SELECT a.seg, COUNT(*), SUM(b.cnt)
FROM a JOIN b ON b.k = a.k
GROUP BY a.seg;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT c_custkey AS k, c_mktsegment AS seg, COUNT(*) AS n
  FROM customer GROUP BY c_custkey, c_mktsegment),
     b AS (
  SELECT o_custkey AS k, COUNT(*) AS cnt
  FROM orders GROUP BY o_custkey)
SELECT a.seg, COUNT(*), SUM(b.cnt)
FROM a JOIN b ON b.k = a.k
GROUP BY a.seg|

DELIMITER ;|

--source suite/ronsql_cte/include/cte_drop.inc
