# body_cte_vs_cte.inc — a WHERE comparison between the outputs of two
# CTEs (RONDB-1124), data-driven CTE suite.
#
#   WITH li AS (...), part_avg AS (...)
#   SELECT ... FROM li JOIN part_avg ON part_avg.pk = li.pk
#   WHERE li.q5 < part_avg.aq
#
# The comparison is written into the filter of the CTE that is looked up
# (part_avg).  The column of the scanned CTE above it (li.q5) travels as
# a linked projection of the lookup: DBSPJ expands it from the row of the
# scan, DBLQH puts it in front of the looked-up CTE's own columns, and
# the filter loads both into typed registers
# (RonSQLPreparer::upper_cte_filter_column; the data nodes and the NDB
# API needed no change, testCteNdbApiFilter Test 41).  Before this a
# statement needed a third CTE to put the two values into one row, as
# the rewrites of TPC-H Q17 and Q2 had.
#
# Accepted: in the WHERE of the main query; the upper side is an output
# of the CTE that is first in FROM, which is scanned and has a GROUP BY;
# the lower side an output of a CTE joined below it; one column on each
# side; = <> < <= > >=, AND and OR of them, and in such an OR a numeric
# column of the first CTE against a numeric constant.  Integers, FLOAT,
# DOUBLE, DATE against DATE, strings of one type and character set.
#
#   cc-01  Q17's shape: the main query aggregates, DOUBLE against the
#          AVG of the lower CTE, the upper CTE has a key of two columns
#   cc-02  Q2's shape: rows to the client, =, ORDER BY and LIMIT
#   cc-03  each operator, an INT GROUP BY column against a BIGINT MIN
#   cc-04  two comparisons: INT against DOUBLE, BIGINT against DOUBLE
#   cc-05  DATE against DATE (MIN and MAX of a DATE column)
#   cc-06  VARCHAR against VARCHAR, a GROUP BY column against a MIN
#   cc-07  a NULL aggregate on either side passes no row
#   cc-08  an OR of two comparisons, and an OR with a constant
#   cc-09  the aggregation reads one column of the upper CTE and the
#          filter another (their positions)
#   cc-10  the lower CTE has no GROUP BY
#   cc-P1 .. cc-P7  what stays refused
#
# Data: custkey k has the five orders k, k + 300, ... k + 1200, with
# o_totalprice = 13.37 * o_orderkey.  No comparison below is nearer to
# equality than 1 where the two sides are computed in different ways (a
# DOUBLE where MySQL has a DECIMAL can differ in the last bit); the
# equalities compare values that are computed the same way on both
# sides.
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

# li has a row per order.  5 * price + 1 is below the average price of
# the customer's five orders for the first order of the customers 1 ..
# 149 (for customer 150 the two differ by 1).
--echo
--echo
--echo === cc-01: Q17's shape, the main query aggregates (149 rows pass) ===
let $QUERY=
WITH li AS (
  SELECT o_custkey AS k, o_orderkey AS ok,
         SUM(o_totalprice) AS q, SUM(o_totalprice * 5 + 1) AS q5
  FROM orders GROUP BY o_custkey, o_orderkey),
     avgq AS (
  SELECT li.k AS k, AVG(li.q) AS aq
  FROM li GROUP BY li.k)
SELECT COUNT(*), SUM(li.q), MIN(li.ok), MAX(li.ok)
FROM li JOIN avgq ON avgq.k = li.k
WHERE li.q5 < avgq.aq;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH li AS (
  SELECT o_custkey AS k, o_orderkey AS ok,
         SUM(o_totalprice) AS q, SUM(o_totalprice * 5 + 1) AS q5
  FROM orders GROUP BY o_custkey, o_orderkey),
     avgq AS (
  SELECT li.k AS k, AVG(li.q) AS aq
  FROM li GROUP BY li.k)
SELECT COUNT(*), SUM(li.q), MIN(li.ok), MAX(li.ok)
FROM li JOIN avgq ON avgq.k = li.k
WHERE li.q5 < avgq.aq|

# eu has a row per part and supplier, mc the lowest cost per part.  One
# row of eu per part has that cost: 100 rows before the LIMIT.
--echo
--echo === cc-02: Q2's shape, rows to the client, =, ORDER BY and LIMIT ===
let $QUERY=
WITH eu AS (
  SELECT l_partkey AS pk, l_suppkey AS sk, MIN(l_extendedprice) AS cost
  FROM lineitem GROUP BY l_partkey, l_suppkey),
     mc AS (
  SELECT eu.pk AS pk, MIN(eu.cost) AS mc
  FROM eu GROUP BY eu.pk)
SELECT eu.pk, eu.sk, eu.cost
FROM eu JOIN mc ON mc.pk = eu.pk
WHERE eu.cost = mc.mc
ORDER BY eu.cost DESC, eu.pk
LIMIT 20;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH eu AS (
  SELECT l_partkey AS pk, l_suppkey AS sk, MIN(l_extendedprice) AS cost
  FROM lineitem GROUP BY l_partkey, l_suppkey),
     mc AS (
  SELECT eu.pk AS pk, MIN(eu.cost) AS mc
  FROM eu GROUP BY eu.pk)
SELECT eu.pk, eu.sk, eu.cost
FROM eu JOIN mc ON mc.pk = eu.pk
WHERE eu.cost = mc.mc
ORDER BY eu.cost DESC, eu.pk
LIMIT 20|

# a.k is the customer, b.mn its first order above 150: k + 300 for the
# customers up to 150, k for the others.
--echo
--echo === cc-03a: INT = BIGINT (customers 151 .. 300) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k = b.mn;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k = b.mn|

--echo
--echo === cc-03b: INT <> BIGINT (customers 1 .. 150) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k <> b.mn;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k <> b.mn|

--echo
--echo === cc-03c: INT < BIGINT (customers 1 .. 150) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k < b.mn;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k < b.mn|

--echo
--echo === cc-03d: INT <= BIGINT (all 300) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k <= b.mn;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k <= b.mn|

--echo
--echo === cc-03e: INT > BIGINT (none) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k > b.mn;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k > b.mn|

--echo
--echo === cc-03f: INT >= BIGINT (customers 151 .. 300) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k >= b.mn;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), MIN(a.k), MAX(a.k)
FROM a JOIN b ON b.k = a.k
WHERE a.k >= b.mn|

# b.q is (17.25 * k + 100.5) / 19, below k from customer 58 on; b.bal is
# 17.25 * k + 100.5, below a.mx = k + 1200 up to customer 67.
--echo
--echo === cc-04: INT > DOUBLE and BIGINT > DOUBLE (customers 58 .. 67) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT c_custkey AS k, SUM(c_acctbal) AS bal, SUM(c_acctbal / 19) AS q
  FROM customer GROUP BY c_custkey)
SELECT a.k, a.mx
FROM a JOIN b ON b.k = a.k
WHERE a.k > b.q AND a.mx > b.bal;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT c_custkey AS k, SUM(c_acctbal) AS bal, SUM(c_acctbal / 19) AS q
  FROM customer GROUP BY c_custkey)
SELECT a.k, a.mx
FROM a JOIN b ON b.k = a.k
WHERE a.k > b.q AND a.mx > b.bal|

# The first order date of a customer is that of order k for the customers
# below 100 and that of order k + 900 for the others; b has order k only.
--echo
--echo === cc-05: DATE = DATE (customers 1 .. 99) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, MIN(o_orderdate) AS d1
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MAX(o_orderdate) AS d2
  FROM orders WHERE o_orderkey <= 300 GROUP BY o_custkey)
SELECT a.k, a.d1
FROM a JOIN b ON b.k = a.k
WHERE a.d1 = b.d2;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, MIN(o_orderdate) AS d1
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MAX(o_orderdate) AS d2
  FROM orders WHERE o_orderkey <= 300 GROUP BY o_custkey)
SELECT a.k, a.d1
FROM a JOIN b ON b.k = a.k
WHERE a.d1 = b.d2|

# Every market segment sorts before every part name (part#1 ..): < keeps
# the 100 customers, > none.
--echo
--echo === cc-06a: VARCHAR < VARCHAR (100 rows) ===
let $QUERY=
WITH a AS (
  SELECT c_custkey AS k, c_mktsegment AS seg, COUNT(*) AS n
  FROM customer WHERE c_custkey <= 100
  GROUP BY c_custkey, c_mktsegment),
     b AS (
  SELECT p_partkey AS k, MIN(p_name) AS pn
  FROM part GROUP BY p_partkey)
SELECT a.k, a.seg
FROM a JOIN b ON b.k = a.k
WHERE a.seg < b.pn;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT c_custkey AS k, c_mktsegment AS seg, COUNT(*) AS n
  FROM customer WHERE c_custkey <= 100
  GROUP BY c_custkey, c_mktsegment),
     b AS (
  SELECT p_partkey AS k, MIN(p_name) AS pn
  FROM part GROUP BY p_partkey)
SELECT a.k, a.seg
FROM a JOIN b ON b.k = a.k
WHERE a.seg < b.pn|

--echo
--echo === cc-06b: VARCHAR > VARCHAR (no row) ===
let $QUERY=
WITH a AS (
  SELECT c_custkey AS k, c_mktsegment AS seg, COUNT(*) AS n
  FROM customer WHERE c_custkey <= 100
  GROUP BY c_custkey, c_mktsegment),
     b AS (
  SELECT p_partkey AS k, MIN(p_name) AS pn
  FROM part GROUP BY p_partkey)
SELECT a.k, a.seg
FROM a JOIN b ON b.k = a.k
WHERE a.seg > b.pn;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT c_custkey AS k, c_mktsegment AS seg, COUNT(*) AS n
  FROM customer WHERE c_custkey <= 100
  GROUP BY c_custkey, c_mktsegment),
     b AS (
  SELECT p_partkey AS k, MIN(p_name) AS pn
  FROM part GROUP BY p_partkey)
SELECT a.k, a.seg
FROM a JOIN b ON b.k = a.k
WHERE a.seg > b.pn|

# o_clerk is NULL for every seventh order: a.mc is NULL for 42 customers,
# b.lc for 43 others.  Of the rest, 114 have a.mc < b.lc.
--echo
--echo === cc-07: a NULL aggregate on either side passes no row (114 rows) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, MAX(o_clerk) AS mc
  FROM orders WHERE o_orderkey <= 300 GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_clerk) AS lc
  FROM orders WHERE o_orderkey > 300 AND o_orderkey <= 600
  GROUP BY o_custkey)
SELECT a.k, a.mc
FROM a JOIN b ON b.k = a.k
WHERE a.mc < b.lc;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, MAX(o_clerk) AS mc
  FROM orders WHERE o_orderkey <= 300 GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_clerk) AS lc
  FROM orders WHERE o_orderkey > 300 AND o_orderkey <= 600
  GROUP BY o_custkey)
SELECT a.k, a.mc
FROM a JOIN b ON b.k = a.k
WHERE a.mc < b.lc|

# a.c counts the orders with a clerk (4 or 5), b.n the orders above 150
# (4 for the customers up to 150, 5 for the others).
--echo
--echo === cc-08a: an OR of two comparisons (150 + 42 rows) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT a.k, a.c
FROM a JOIN b ON b.k = a.k
WHERE a.k = b.mn OR a.c > b.n;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT a.k, a.c
FROM a JOIN b ON b.k = a.k
WHERE a.k = b.mn OR a.c > b.n|

--echo
--echo === cc-08b: an OR with a constant (150 + 3 rows) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT a.k, a.c
FROM a JOIN b ON b.k = a.k
WHERE a.k = b.mn OR a.k < 4;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT a.k, a.c
FROM a JOIN b ON b.k = a.k
WHERE a.k = b.mn OR a.k < 4|

--echo
--echo === cc-09: the aggregation reads a.mx, the filter a.c (42 rows pass) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), SUM(a.mx), SUM(b.n)
FROM a JOIN b ON b.k = a.k
WHERE a.c > b.n;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, COUNT(o_clerk) AS c, MAX(o_orderkey) AS mx
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS k, MIN(o_orderkey) AS mn, COUNT(*) AS n
  FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey)
SELECT COUNT(*), SUM(a.mx), SUM(b.n)
FROM a JOIN b ON b.k = a.k
WHERE a.c > b.n|

# s.m is the average of a.v, 50170.925; the nearest a.v is 33 away.
--echo
--echo === cc-10: the lower CTE has no GROUP BY (customers 151 .. 300) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v
  FROM orders GROUP BY o_custkey),
     s AS (
  SELECT AVG(a.v) AS m FROM a)
SELECT a.k, a.v
FROM a, s
WHERE a.v > s.m;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v
  FROM orders GROUP BY o_custkey),
     s AS (
  SELECT AVG(a.v) AS m FROM a)
SELECT a.k, a.v
FROM a, s
WHERE a.v > s.m|

DELIMITER ;|

--echo
--echo === cc-P1 (rejection): inside a CTE body ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, MAX(o_orderkey) AS mx FROM orders GROUP BY o_custkey), b AS (SELECT o_custkey AS k, MIN(o_orderkey) AS mn FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey), c AS (SELECT a.k AS k, COUNT(*) AS n FROM a JOIN b ON b.k = a.k WHERE a.k < b.mn GROUP BY a.k) SELECT c.k FROM c;' 2>&1

--echo
--echo === cc-P2 (rejection): the upper CTE is itself looked up ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, MAX(o_orderkey) AS mx FROM orders GROUP BY o_custkey), b AS (SELECT o_custkey AS k, MIN(o_orderkey) AS mn FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey) SELECT cu.c_custkey FROM customer AS cu JOIN a ON a.k = cu.c_custkey JOIN b ON b.k = a.k WHERE a.k < b.mn;' 2>&1

--echo
--echo === cc-P3 (rejection): two CTEs looked up beside each other ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, MAX(o_orderkey) AS mx FROM orders GROUP BY o_custkey), b AS (SELECT o_custkey AS k, MIN(o_orderkey) AS mn FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey) SELECT cu.c_custkey FROM customer AS cu JOIN a ON a.k = cu.c_custkey JOIN b ON b.k = cu.c_custkey WHERE a.k < b.mn;' 2>&1

--echo
--echo === cc-P4 (rejection): arithmetic on a side ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, MAX(o_orderkey) AS mx FROM orders GROUP BY o_custkey), b AS (SELECT o_custkey AS k, MIN(o_orderkey) AS mn FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey) SELECT a.k FROM a JOIN b ON b.k = a.k WHERE a.k + 1 < b.mn;' 2>&1

--echo
--echo === cc-P5 (rejection): a DECIMAL GROUP BY column ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT c_custkey AS k, c_acctbal AS bal, COUNT(*) AS n FROM customer GROUP BY c_custkey, c_acctbal), b AS (SELECT c_custkey AS k, SUM(c_acctbal) AS s FROM customer GROUP BY c_custkey) SELECT a.k FROM a JOIN b ON b.k = a.k WHERE a.bal < b.s;' 2>&1

--echo
--echo === cc-P6 (rejection): the first CTE is selected by its key, not scanned ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH a AS (SELECT o_custkey AS k, MAX(o_orderkey) AS mx FROM orders GROUP BY o_custkey), b AS (SELECT o_custkey AS k, MIN(o_orderkey) AS mn FROM orders WHERE o_orderkey > 150 GROUP BY o_custkey) SELECT a.k FROM a JOIN b ON b.k = a.k WHERE a.k = 7 AND a.mx > b.mn;' 2>&1

--echo
--echo === cc-P7 (rejection): the first CTE has no GROUP BY ===
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'WITH s AS (SELECT MAX(o_orderkey) AS m FROM orders), t AS (SELECT MIN(o_orderkey) AS n FROM orders) SELECT s.m FROM s, t WHERE s.m > t.n;' 2>&1

--source suite/ronsql_cte/include/cte_drop.inc
