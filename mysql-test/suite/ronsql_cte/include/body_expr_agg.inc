# body_expr_agg.inc — an aggregate over an arithmetic expression as a CTE
# output (RONDB-1124), data-driven CTE suite.
#
# A CTE output could be SUM / MIN / MAX / AVG of a plain column only: the
# preparer gives each output a virtual column type, and it had none for an
# expression ("CTE aggregate over complex expression not yet supported.").
# The data nodes always ran such a body.  They decide the type of an
# expression for each row; what reads the output (the filter of a CTE
# scan, the load of another aggregation) reads its 8 bytes by the declared
# type, so the preparer has to predict it
# (RonSQLPreparer::resolve_expr_result_type):
#
#   integer column, integer constant   BIGINT, unsigned as the column
#   DECIMAL scale 0                    BIGINT
#   DECIMAL with a scale, FLOAT, DOUBLE  DOUBLE
#   a + b, a - b, a * b                DOUBLE if either is, unsigned if either is
#   a % b                              DOUBLE if either is, unsigned as a
#   a / b                              DOUBLE
#   a DIV b                            BIGINT
#
# A wrong prediction is not reported: the bytes are read as the other
# type.  So each case below prints the output, compares it or aggregates
# it again, for one operator and operand type.
#
#   ea-01  SUM(DECIMAL * INT), printed
#   ea-02  the same kind in the main WHERE and ORDER BY
#   ea-03  signed integer expressions: SUM, MIN, MAX
#   ea-04  unsigned integer expressions, %
#   ea-05  / and DIV over INT and DECIMAL
#   ea-06  DECIMAL scale 0, BIGINT UNSIGNED, DECIMAL - DECIMAL
#   ea-07  AVG of an expression
#   ea-08  the output aggregated by the main query
#   ea-09  the output aggregated by a second CTE
#   ea-10  an expression over the output of another CTE
#   ea-11  a DOUBLE column in the expression, compared (not printed)
#   ea-12  a constant minus a column in parentheses, as in the revenue of
#          TPC-H Q15, price * (1 - discount): INT and DECIMAL inside,
#          DECIMAL * DECIMAL printed at scale 4
#   ea-13  the same with a FLOAT column inside, compared (not printed)
#
# CASE, GREATEST and LEAST as the argument stay refused (their type can
# differ by row): ronsql.ronsql_cte_case Tests 19 and 20, and avg-P3 of
# body_avg.inc.
#
# Display: a value that MySQL computes as an exact DECIMAL is a double
# here, printed at MySQL's scale.  The data stays where both print the
# same digits.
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
--echo === ea-01: SUM(DECIMAL * INT) as a CTE output, printed at scale 2 ===
let $QUERY=
WITH a AS (
  SELECT l_orderkey AS k, SUM(l_extendedprice * l_quantity) AS v
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k, a.v FROM a WHERE a.k < 40;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT l_orderkey AS k, SUM(l_extendedprice * l_quantity) AS v
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k, a.v FROM a WHERE a.k < 40|

--echo
--echo === ea-02: the output in the main WHERE and ORDER BY ===
let $QUERY=
WITH a AS (
  SELECT o_orderkey AS k, SUM(o_totalprice * 2) AS v
  FROM orders GROUP BY o_orderkey)
SELECT a.k, a.v FROM a WHERE a.v > 39000 ORDER BY a.v DESC;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_orderkey AS k, SUM(o_totalprice * 2) AS v
  FROM orders GROUP BY o_orderkey)
SELECT a.k, a.v FROM a WHERE a.v > 39000 ORDER BY a.v DESC|

--echo
--echo === ea-03: signed integer expressions: SUM, MIN, MAX ===
let $QUERY=
WITH a AS (
  SELECT l_orderkey AS k,
         SUM(l_quantity * l_linenumber - 3) AS v,
         MIN(l_quantity - l_linenumber) AS lo,
         MAX(l_quantity + l_linenumber) AS hi
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k, a.v, a.lo, a.hi FROM a WHERE a.k < 40;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT l_orderkey AS k,
         SUM(l_quantity * l_linenumber - 3) AS v,
         MIN(l_quantity - l_linenumber) AS lo,
         MAX(l_quantity + l_linenumber) AS hi
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k, a.v, a.lo, a.hi FROM a WHERE a.k < 40|

--echo
--echo === ea-04: unsigned integer expressions, and % ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k,
         SUM(o_shippriority * 3) AS v,
         MAX(o_shippriority % 3) AS m
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v, a.m FROM a WHERE a.k < 30;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k,
         SUM(o_shippriority * 3) AS v,
         MAX(o_shippriority % 3) AS m
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.v, a.m FROM a WHERE a.k < 30|

--echo
--echo === ea-05: / (scale + 4) and DIV (integer) over INT and DECIMAL ===
let $QUERY=
WITH a AS (
  SELECT l_orderkey AS k,
         SUM(l_extendedprice / 4) AS q,
         SUM(l_quantity / 4) AS r,
         SUM(l_quantity DIV 4) AS d,
         SUM(l_extendedprice DIV 7) AS e
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k, a.q, a.r, a.d, a.e FROM a WHERE a.k < 30;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT l_orderkey AS k,
         SUM(l_extendedprice / 4) AS q,
         SUM(l_quantity / 4) AS r,
         SUM(l_quantity DIV 4) AS d,
         SUM(l_extendedprice DIV 7) AS e
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k, a.q, a.r, a.d, a.e FROM a WHERE a.k < 30|

--echo
--echo === ea-06: DECIMAL scale 0, BIGINT UNSIGNED, DECIMAL - DECIMAL ===
let $QUERY=
WITH a AS (
  SELECT s_nationkey AS k,
         SUM(s_margin * 2) AS v,
         SUM(s_total_sales + s_suppkey) AS t,
         MAX(s_acctbal - s_margin) AS x
  FROM supplier GROUP BY s_nationkey)
SELECT a.k, a.v, a.t, a.x FROM a;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT s_nationkey AS k,
         SUM(s_margin * 2) AS v,
         SUM(s_total_sales + s_suppkey) AS t,
         MAX(s_acctbal - s_margin) AS x
  FROM supplier GROUP BY s_nationkey)
SELECT a.k, a.v, a.t, a.x FROM a|

--echo
--echo === ea-07: AVG of an expression (scale 4 for integers, scale + 4) ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k,
         AVG(o_shippriority + 1) AS av,
         AVG(o_totalprice * 2) AS ap
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.av, a.ap FROM a WHERE a.k < 30;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT o_custkey AS k,
         AVG(o_shippriority + 1) AS av,
         AVG(o_totalprice * 2) AS ap
  FROM orders GROUP BY o_custkey)
SELECT a.k, a.av, a.ap FROM a WHERE a.k < 30|

--echo
--echo === ea-08: the output aggregated by the main query ===
let $QUERY=
WITH a AS (
  SELECT l_orderkey AS k, SUM(l_extendedprice * l_quantity) AS v
  FROM lineitem GROUP BY l_orderkey)
SELECT COUNT(*), SUM(a.v), MAX(a.v) FROM a;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT l_orderkey AS k, SUM(l_extendedprice * l_quantity) AS v
  FROM lineitem GROUP BY l_orderkey)
SELECT COUNT(*), SUM(a.v), MAX(a.v) FROM a|

--echo
--echo === ea-09: the output aggregated by a second CTE ===
let $QUERY=
WITH a AS (
  SELECT l_orderkey AS k, SUM(l_extendedprice * l_quantity) AS v
  FROM lineitem GROUP BY l_orderkey),
     b AS (
  SELECT SUM(a.v) AS total, MAX(a.v) AS hi FROM a)
SELECT b.total, b.hi FROM b;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT l_orderkey AS k, SUM(l_extendedprice * l_quantity) AS v
  FROM lineitem GROUP BY l_orderkey),
     b AS (
  SELECT SUM(a.v) AS total, MAX(a.v) AS hi FROM a)
SELECT b.total, b.hi FROM b|

--echo
--echo === ea-10: an expression over the output of another CTE ===
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT SUM(a.v * 2) AS dbl, MAX(a.v + 1) AS hi FROM a)
SELECT b.dbl, b.hi FROM b;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH a AS (
  SELECT o_custkey AS k, SUM(o_totalprice) AS v
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT SUM(a.v * 2) AS dbl, MAX(a.v + 1) AS hi FROM a)
SELECT b.dbl, b.hi FROM b|

--echo
--echo === ea-11: a DOUBLE column in the expression, compared ===
let $QUERY=
WITH a AS (
  SELECT l_orderkey AS k, MAX(l_tax * l_quantity) AS m
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k FROM a WHERE a.m > 3 AND a.k < 200;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT l_orderkey AS k, MAX(l_tax * l_quantity) AS m
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k FROM a WHERE a.m > 3 AND a.k < 200|

--echo
--echo === ea-12: a constant minus a column in parentheses (scale 2, 2 and 4, and an integer) ===
let $QUERY=
WITH a AS (
  SELECT s_nationkey AS k,
         SUM(s_acctbal * (100 - s_suppkey)) AS v,
         SUM(s_suppkey * (2000 - s_acctbal)) AS w,
         SUM(s_acctbal * (2000 - s_acctbal)) AS x,
         MIN(100 - s_suppkey) AS lo
  FROM supplier GROUP BY s_nationkey)
SELECT a.k, a.v, a.w, a.x, a.lo FROM a;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT s_nationkey AS k,
         SUM(s_acctbal * (100 - s_suppkey)) AS v,
         SUM(s_suppkey * (2000 - s_acctbal)) AS w,
         SUM(s_acctbal * (2000 - s_acctbal)) AS x,
         MIN(100 - s_suppkey) AS lo
  FROM supplier GROUP BY s_nationkey)
SELECT a.k, a.v, a.w, a.x, a.lo FROM a|

# l_discount is a FLOAT, 0.00 to 0.09 by the last digit of the order key.
# The orders 180 .. 184 and 190 .. 199 pass; without the discount 177 ..
# 199 would.  The nearest value is 6.7 from the limit.
--echo
--echo === ea-13: price * (1 - discount) with a FLOAT discount, compared ===
let $QUERY=
WITH a AS (
  SELECT l_orderkey AS k, SUM(l_extendedprice * (1 - l_discount)) AS v
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k FROM a WHERE a.v > 2760 AND a.k < 200;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH a AS (
  SELECT l_orderkey AS k, SUM(l_extendedprice * (1 - l_discount)) AS v
  FROM lineitem GROUP BY l_orderkey)
SELECT a.k FROM a WHERE a.v > 2760 AND a.k < 200|

DELIMITER ;|

--source suite/ronsql_cte/include/cte_drop.inc
