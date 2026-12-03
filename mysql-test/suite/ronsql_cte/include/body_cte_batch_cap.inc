# body_cte_batch_cap.inc — batched CTE lookups (cte_lookup_batch_plan.md,
# RONDB-1124) under DBSPJ error insert 17543, data-driven CTE suite.
#
# With 17543 set DBSPJ sends a CTE_LOOKUP_BATCH_REQ at 2 keys instead of
# 64, so one parent batch needs many batches per owner node, and the
# open buffers are flushed at the cap far more often than at the end of
# the parent batch.  Three shapes of body_cte_batch.inc, compared with
# mysqld:
#   cbc-1  (= cb-3)  LEFT, GROUP BY a parent column: per-key AttrInfo
#   cbc-2  (= cb-10) CTE lookup in a CTE body, LEFT, NULL-only groups
#   cbc-3  (= cb-11) a real-table lookup before the CTE lookup
#
# No ronsql_cte_jit mirror: `ALL ERROR 0` would also clear the JIT
# mirror's strict-compile error inserts (4064 / 5120).
--source include/have_ndb.inc
--source include/have_debug.inc
--source include/have_ndb_debug.inc
--disable_warnings
call mtr.add_suppression("Schema dist coordinator detected timeout");
call mtr.add_suppression("Participant timeout");
--enable_warnings
--let $strict_diff=yes
--source suite/ronsql_cte/include/cte_schema.inc
--source suite/ronsql_cte/include/cte_data.inc

--exec $NDB_MGM -e "ALL ERROR 17543" > /dev/null

DELIMITER |;

--echo
--echo === cbc-1: LEFT, GROUP BY a parent column, 2 keys per batch ===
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
--echo === cbc-2: CTE lookup in a CTE body, LEFT, 2 keys per batch ===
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
--echo === cbc-3: a real-table lookup before the CTE lookup, 2 keys per batch ===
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

DELIMITER ;|

--exec $NDB_MGM -e "ALL ERROR 0" > /dev/null

--source suite/ronsql_cte/include/cte_drop.inc
