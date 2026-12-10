# cte_batch_cap_cases.inc — five shapes of body_cte_batch.inc with batched
# CTE lookups, each compared with mysqld: cbc-1 to cbc-5, described in
# body_cte_batch_cap.inc.  Sourced by body_cte_batch_cap.inc (DBSPJ error
# insert 17543: 2 keys per batch) and by body_cte_batch_break.inc (DBLQH
# 5166 and DBSPJ 17544: a real-time break after every key and row).
# $cbc_how ends each case's title.

DELIMITER |;

--echo
--echo === cbc-1: LEFT, GROUP BY a parent column, $cbc_how ===
let $QUERY=
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT l.l_linenumber, COUNT(*) AS cnt, COUNT(oc.n) AS matched,
       SUM(oc.sp) AS ssp
FROM lineitem AS l LEFT JOIN oc ON oc.ok = l.l_orderkey
GROUP BY l.l_linenumber;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT l.l_linenumber, COUNT(*) AS cnt, COUNT(oc.n) AS matched,
       SUM(oc.sp) AS ssp
FROM lineitem AS l LEFT JOIN oc ON oc.ok = l.l_orderkey
GROUP BY l.l_linenumber|

--echo
--echo === cbc-2: CTE lookup in a CTE body, LEFT, $cbc_how ===
let $QUERY=
WITH pc AS (
  SELECT p_partkey AS pk, COUNT(*) AS n, MAX(p_size) AS sz
  FROM part WHERE p_size <= 25 GROUP BY p_partkey),
     ls AS (
  SELECT l.l_partkey AS lp, COUNT(*) AS cnt, SUM(pc.n) AS sn,
         MAX(pc.sz) AS msz
  FROM lineitem AS l LEFT JOIN pc ON pc.pk = l.l_partkey
  GROUP BY l.l_partkey)
SELECT lp, cnt, sn, msz FROM ls;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH pc AS (
  SELECT p_partkey AS pk, COUNT(*) AS n, MAX(p_size) AS sz
  FROM part WHERE p_size <= 25 GROUP BY p_partkey),
     ls AS (
  SELECT l.l_partkey AS lp, COUNT(*) AS cnt, SUM(pc.n) AS sn,
         MAX(pc.sz) AS msz
  FROM lineitem AS l LEFT JOIN pc ON pc.pk = l.l_partkey
  GROUP BY l.l_partkey)
SELECT lp, cnt, sn, msz FROM ls|

--echo
--echo === cbc-3: a real-table lookup before the CTE lookup, $cbc_how ===
let $QUERY=
WITH cc AS (
  SELECT o_custkey AS ck, COUNT(*) AS n, SUM(o_shippriority) AS sp
  FROM orders WHERE o_shippriority < 2 GROUP BY o_custkey)
SELECT COUNT(*) AS cnt, COUNT(cc.n) AS matched, SUM(cc.sp) AS ssp
FROM lineitem AS l
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
LEFT JOIN cc ON cc.ck = o.o_custkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH cc AS (
  SELECT o_custkey AS ck, COUNT(*) AS n, SUM(o_shippriority) AS sp
  FROM orders WHERE o_shippriority < 2 GROUP BY o_custkey)
SELECT COUNT(*) AS cnt, COUNT(cc.n) AS matched, SUM(cc.sp) AS ssp
FROM lineitem AS l
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
LEFT JOIN cc ON cc.ck = o.o_custkey|

--echo
--echo === cbc-4: INNER middle, INNER leaf, $cbc_how ===
let $QUERY=
WITH oa AS (
  SELECT o_orderkey AS ok, COUNT(*) AS n, SUM(o_shippriority) AS sp
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey),
     ob AS (
  SELECT o_orderkey AS ok2, MAX(o_shippriority) AS mp, COUNT(*) AS n2
  FROM orders WHERE o_shippriority > 0 GROUP BY o_orderkey)
SELECT l.l_linenumber, COUNT(*) AS cnt, SUM(oa.n) AS sn, SUM(oa.sp) AS ssp,
       SUM(ob.mp) AS smp, SUM(ob.n2) AS sn2
FROM lineitem AS l
JOIN oa ON oa.ok = l.l_orderkey
JOIN ob ON ob.ok2 = l.l_orderkey
GROUP BY l.l_linenumber;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH oa AS (
  SELECT o_orderkey AS ok, COUNT(*) AS n, SUM(o_shippriority) AS sp
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey),
     ob AS (
  SELECT o_orderkey AS ok2, MAX(o_shippriority) AS mp, COUNT(*) AS n2
  FROM orders WHERE o_shippriority > 0 GROUP BY o_orderkey)
SELECT l.l_linenumber, COUNT(*) AS cnt, SUM(oa.n) AS sn, SUM(oa.sp) AS ssp,
       SUM(ob.mp) AS smp, SUM(ob.n2) AS sn2
FROM lineitem AS l
JOIN oa ON oa.ok = l.l_orderkey
JOIN ob ON ob.ok2 = l.l_orderkey
GROUP BY l.l_linenumber|

--echo
--echo === cbc-5: LEFT middle, INNER leaf, $cbc_how ===
let $QUERY=
WITH oa AS (
  SELECT o_orderkey AS ok, COUNT(*) AS n, SUM(o_shippriority) AS sp
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey),
     ob AS (
  SELECT o_orderkey AS ok2, MAX(o_shippriority) AS mp, COUNT(*) AS n2
  FROM orders WHERE o_shippriority > 0 GROUP BY o_orderkey)
SELECT l.l_suppkey, COUNT(*) AS cnt, COUNT(oa.n) AS ma, SUM(oa.sp) AS ssp,
       SUM(ob.mp) AS smp
FROM lineitem AS l
LEFT JOIN oa ON oa.ok = l.l_orderkey
JOIN ob ON ob.ok2 = l.l_orderkey
GROUP BY l.l_suppkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH oa AS (
  SELECT o_orderkey AS ok, COUNT(*) AS n, SUM(o_shippriority) AS sp
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey),
     ob AS (
  SELECT o_orderkey AS ok2, MAX(o_shippriority) AS mp, COUNT(*) AS n2
  FROM orders WHERE o_shippriority > 0 GROUP BY o_orderkey)
SELECT l.l_suppkey, COUNT(*) AS cnt, COUNT(oa.n) AS ma, SUM(oa.sp) AS ssp,
       SUM(ob.mp) AS smp
FROM lineitem AS l
LEFT JOIN oa ON oa.ok = l.l_orderkey
JOIN ob ON ob.ok2 = l.l_orderkey
GROUP BY l.l_suppkey|

DELIMITER ;|
