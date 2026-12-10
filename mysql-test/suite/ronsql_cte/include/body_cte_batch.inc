# body_cte_batch.inc — batched CTE lookups (cte_lookup_batch_plan.md,
# RONDB-1124), data-driven CTE suite.
#
# FOCUS: a join to a grouped CTE whose CTE lookup feeds an aggregation
# (the main query's, or that of the CTE whose body holds the lookup).
# DBSPJ sends the keys of a parent batch per owner node in one
# CTE_LOOKUP_BATCH_REQ (at most 990 keys), and the owner feeds the hits
# and, for a LEFT JOIN, the NULL-extended rows of the misses itself.
# The cases compare RonSQL with mysqld over thousands of parent rows
# (lineitem, 3000 rows, several root batches per fragment), with hits
# and misses, without and with a parent column in the GROUP BY (each
# key then carries its own AttrInfo, and a NULL row must carry the
# parent column).
#
# Data facts used (cte_data.inc): o_shippriority = MOD(o_orderkey,5), so
# `o_shippriority < 2` keeps 600 of 1500 orders and, as all five orders
# of a custkey k have o_shippriority = MOD(k,5), 120 of 300 customers;
# p_size = MOD(p_partkey,50)+1, so `p_size <= 25` keeps 50 of 100
# parts; every lineitem row has l_partkey in 1..100 and l_linenumber
# in {1, 2}.
#
# Case map:
#   cb-1   INNER, scalar: lineitem JOIN oc (600 orders, 1200 hits)
#   cb-2   LEFT, scalar: COUNT(*), COUNT(oc.n) (hits only) — 1800 misses
#   cb-3   LEFT, GROUP BY a parent column (l_linenumber): per-key
#          AttrInfo, every group mixes hits and NULL rows
#   cb-4   INNER, GROUP BY a parent column (l_suppkey, 50 groups)
#   cb-5   LEFT, GROUP BY the parent's join column (l_partkey): the 50
#          missing parts are groups of NULL rows only (matched 0,
#          MAX NULL)
#   cb-6   INNER twin of cb-5: only the 50 matched parts
#   cb-7   LEFT, GROUP BY a CTE column: the NULL rows form a NULL group
#   cb-8   the TPC-H Q13 shape (customer LEFT JOIN order counts, GROUP
#          BY the count)
#   cb-9   CTE lookup in a CTE body, INNER, the body grouped by a parent
#          column (l_linenumber); per row in v1 (batching in CTE bodies
#          is a later step), kept for that step
#   cb-10  CTE lookup in a CTE body, LEFT, grouped by the join column:
#          the NULL rows of the misses go into the CTE's groups; per row
#          in v1 as cb-9
#   cb-11  a real-table lookup between the root scan and the CTE lookup
#          (lineitem JOIN orders LEFT JOIN cc): the lookup's parent
#          batch completes on the orders lookup
#
# Batched CTE lookups in the middle of an aggregation chain
# (cte_lookup_batch_intermediate_plan.md): two grouped CTEs joined on
# the same key are chained by RonSQL (root -> first CTE -> second CTE,
# the second the aggregation leaf).  The first, the middle lookup, now
# batches too: its rows come back in the CTE_LOOKUP_CONF of each batch
# and drive the leaf, a LEFT miss as the NULL-extended row of the
# outer-chain protocol.  Data facts: `o_shippriority < 2` keeps 600 of
# 1500 orders (1200 of 3000 lineitem rows hit), `o_shippriority > 0`
# keeps 1200 (2400 lineitem rows hit), `o_orderkey > 1350` keeps the
# orders of customers 151..300.
#   cb-12  the offline_fs_multi shape: customer JOIN order_stats JOIN
#          recent_stats on the customer key, GROUP BY c_nationkey (the
#          middle always hits, the leaf misses for half the customers)
#   cb-13  INNER middle, INNER leaf, both with misses, 3000 parent rows
#   cb-14  LEFT middle, LEFT leaf, scalar: NULL rows of the middle reach
#          the leaf, which misses for some of them
#   cb-15  LEFT middle, INNER leaf keyed on the root: the middle's NULL
#          rows drive the leaf, which keeps those it matches
#   cb-16  INNER middle, LEFT leaf
#   cb-17  a middle CTE grouped by a wide VARCHAR (about 900 bytes, a
#          local table cbw), the main query grouped by that column, so
#          every row of the middle carries it: a batch reply is larger
#          than one message and is sent fragmented (in release builds
#          too)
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
--echo === cb-1: INNER, scalar, 3000 parent rows ===
let $QUERY=
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT COUNT(*) AS cnt, SUM(oc.sp) AS ssp, SUM(oc.n) AS sn
FROM lineitem AS l JOIN oc ON oc.ok = l.l_orderkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT COUNT(*) AS cnt, SUM(oc.sp) AS ssp, SUM(oc.n) AS sn
FROM lineitem AS l JOIN oc ON oc.ok = l.l_orderkey|

--echo
--echo === cb-2: LEFT, scalar, NULL rows of the misses ===
let $QUERY=
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT COUNT(*) AS cnt, COUNT(oc.n) AS matched, SUM(oc.sp) AS ssp,
       MIN(oc.n) AS mn
FROM lineitem AS l LEFT JOIN oc ON oc.ok = l.l_orderkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT COUNT(*) AS cnt, COUNT(oc.n) AS matched, SUM(oc.sp) AS ssp,
       MIN(oc.n) AS mn
FROM lineitem AS l LEFT JOIN oc ON oc.ok = l.l_orderkey|

--echo
--echo === cb-3: LEFT, GROUP BY a parent column (per-key AttrInfo) ===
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
--echo === cb-4: INNER, GROUP BY a parent column (50 groups) ===
let $QUERY=
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT l.l_suppkey, COUNT(*) AS cnt, SUM(oc.sp) AS ssp, MAX(oc.n) AS mx
FROM lineitem AS l JOIN oc ON oc.ok = l.l_orderkey
GROUP BY l.l_suppkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT l.l_suppkey, COUNT(*) AS cnt, SUM(oc.sp) AS ssp, MAX(oc.n) AS mx
FROM lineitem AS l JOIN oc ON oc.ok = l.l_orderkey
GROUP BY l.l_suppkey|

--echo
--echo === cb-5: LEFT, GROUP BY the join column, NULL-only groups ===
let $QUERY=
WITH pc AS (
  SELECT p_partkey AS pk, COUNT(*) AS n, MAX(p_size) AS sz
  FROM part WHERE p_size <= 25 GROUP BY p_partkey)
SELECT l.l_partkey, COUNT(*) AS cnt, COUNT(pc.n) AS matched,
       MAX(pc.sz) AS msz
FROM lineitem AS l LEFT JOIN pc ON pc.pk = l.l_partkey
GROUP BY l.l_partkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH pc AS (
  SELECT p_partkey AS pk, COUNT(*) AS n, MAX(p_size) AS sz
  FROM part WHERE p_size <= 25 GROUP BY p_partkey)
SELECT l.l_partkey, COUNT(*) AS cnt, COUNT(pc.n) AS matched,
       MAX(pc.sz) AS msz
FROM lineitem AS l LEFT JOIN pc ON pc.pk = l.l_partkey
GROUP BY l.l_partkey|

--echo
--echo === cb-6: INNER twin of cb-5 ===
let $QUERY=
WITH pc AS (
  SELECT p_partkey AS pk, COUNT(*) AS n, MAX(p_size) AS sz
  FROM part WHERE p_size <= 25 GROUP BY p_partkey)
SELECT l.l_partkey, COUNT(*) AS cnt, SUM(pc.n) AS sn, MAX(pc.sz) AS msz
FROM lineitem AS l JOIN pc ON pc.pk = l.l_partkey
GROUP BY l.l_partkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH pc AS (
  SELECT p_partkey AS pk, COUNT(*) AS n, MAX(p_size) AS sz
  FROM part WHERE p_size <= 25 GROUP BY p_partkey)
SELECT l.l_partkey, COUNT(*) AS cnt, SUM(pc.n) AS sn, MAX(pc.sz) AS msz
FROM lineitem AS l JOIN pc ON pc.pk = l.l_partkey
GROUP BY l.l_partkey|

--echo
--echo === cb-7: LEFT, GROUP BY a CTE column, a NULL group of misses ===
let $QUERY=
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT oc.sp, COUNT(*) AS cnt
FROM lineitem AS l LEFT JOIN oc ON oc.ok = l.l_orderkey
GROUP BY oc.sp;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH oc AS (
  SELECT o_orderkey AS ok, SUM(o_shippriority) AS sp, COUNT(*) AS n
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey)
SELECT oc.sp, COUNT(*) AS cnt
FROM lineitem AS l LEFT JOIN oc ON oc.ok = l.l_orderkey
GROUP BY oc.sp|

--echo
--echo === cb-8: the TPC-H Q13 shape ===
let $QUERY=
WITH c_orders AS (
  SELECT o_custkey AS ck, COUNT(*) AS c_count
  FROM orders WHERE o_shippriority < 2 GROUP BY o_custkey)
SELECT c_orders.c_count, COUNT(*) AS custdist
FROM customer AS c LEFT JOIN c_orders ON c_orders.ck = c.c_custkey
GROUP BY c_orders.c_count;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH c_orders AS (
  SELECT o_custkey AS ck, COUNT(*) AS c_count
  FROM orders WHERE o_shippriority < 2 GROUP BY o_custkey)
SELECT c_orders.c_count, COUNT(*) AS custdist
FROM customer AS c LEFT JOIN c_orders ON c_orders.ck = c.c_custkey
GROUP BY c_orders.c_count|

--echo
--echo === cb-9: CTE lookup in a CTE body, INNER ===
let $QUERY=
WITH pc AS (
  SELECT p_partkey AS pk, COUNT(*) AS n, MAX(p_size) AS sz
  FROM part WHERE p_size <= 25 GROUP BY p_partkey),
     ls AS (
  SELECT l.l_linenumber AS ln, COUNT(*) AS cnt, SUM(pc.n) AS sn,
         MAX(pc.sz) AS msz
  FROM lineitem AS l JOIN pc ON pc.pk = l.l_partkey
  GROUP BY l.l_linenumber)
SELECT ln, cnt, sn, msz FROM ls;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH pc AS (
  SELECT p_partkey AS pk, COUNT(*) AS n, MAX(p_size) AS sz
  FROM part WHERE p_size <= 25 GROUP BY p_partkey),
     ls AS (
  SELECT l.l_linenumber AS ln, COUNT(*) AS cnt, SUM(pc.n) AS sn,
         MAX(pc.sz) AS msz
  FROM lineitem AS l JOIN pc ON pc.pk = l.l_partkey
  GROUP BY l.l_linenumber)
SELECT ln, cnt, sn, msz FROM ls|

--echo
--echo === cb-10: CTE lookup in a CTE body, LEFT, NULL rows into the CTE ===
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
--echo === cb-11: a real-table lookup before the CTE lookup ===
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
--echo === cb-12: the offline_fs_multi shape, a batched middle CTE lookup ===
let $QUERY=
WITH order_stats AS (
  SELECT o_custkey AS k, COUNT(*) AS cnt, SUM(o_shippriority) AS sp
  FROM orders GROUP BY o_custkey),
     recent_stats AS (
  SELECT o_custkey AS k2, COUNT(*) AS recent_cnt
  FROM orders WHERE o_orderkey > 1350 GROUP BY o_custkey)
SELECT c.c_nationkey, COUNT(*) AS cnt, SUM(order_stats.cnt) AS so,
       SUM(order_stats.sp) AS ssp, SUM(recent_stats.recent_cnt) AS sr
FROM customer AS c
JOIN order_stats ON order_stats.k = c.c_custkey
JOIN recent_stats ON recent_stats.k2 = c.c_custkey
GROUP BY c.c_nationkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH order_stats AS (
  SELECT o_custkey AS k, COUNT(*) AS cnt, SUM(o_shippriority) AS sp
  FROM orders GROUP BY o_custkey),
     recent_stats AS (
  SELECT o_custkey AS k2, COUNT(*) AS recent_cnt
  FROM orders WHERE o_orderkey > 1350 GROUP BY o_custkey)
SELECT c.c_nationkey, COUNT(*) AS cnt, SUM(order_stats.cnt) AS so,
       SUM(order_stats.sp) AS ssp, SUM(recent_stats.recent_cnt) AS sr
FROM customer AS c
JOIN order_stats ON order_stats.k = c.c_custkey
JOIN recent_stats ON recent_stats.k2 = c.c_custkey
GROUP BY c.c_nationkey|

--echo
--echo === cb-13: INNER middle, INNER leaf, both with misses ===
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
--echo === cb-14: LEFT middle, LEFT leaf, scalar ===
let $QUERY=
WITH oa AS (
  SELECT o_orderkey AS ok, COUNT(*) AS n, SUM(o_shippriority) AS sp
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey),
     ob AS (
  SELECT o_orderkey AS ok2, MAX(o_shippriority) AS mp, COUNT(*) AS n2
  FROM orders WHERE o_shippriority > 0 GROUP BY o_orderkey)
SELECT COUNT(*) AS cnt, COUNT(oa.n) AS ma, SUM(oa.sp) AS ssp,
       COUNT(ob.mp) AS mb, SUM(ob.mp) AS smp
FROM lineitem AS l
LEFT JOIN oa ON oa.ok = l.l_orderkey
LEFT JOIN ob ON ob.ok2 = l.l_orderkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH oa AS (
  SELECT o_orderkey AS ok, COUNT(*) AS n, SUM(o_shippriority) AS sp
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey),
     ob AS (
  SELECT o_orderkey AS ok2, MAX(o_shippriority) AS mp, COUNT(*) AS n2
  FROM orders WHERE o_shippriority > 0 GROUP BY o_orderkey)
SELECT COUNT(*) AS cnt, COUNT(oa.n) AS ma, SUM(oa.sp) AS ssp,
       COUNT(ob.mp) AS mb, SUM(ob.mp) AS smp
FROM lineitem AS l
LEFT JOIN oa ON oa.ok = l.l_orderkey
LEFT JOIN ob ON ob.ok2 = l.l_orderkey|

--echo
--echo === cb-15: LEFT middle, INNER leaf keyed on the root ===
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

--echo
--echo === cb-16: INNER middle, LEFT leaf ===
let $QUERY=
WITH oa AS (
  SELECT o_orderkey AS ok, COUNT(*) AS n, SUM(o_shippriority) AS sp
  FROM orders WHERE o_shippriority < 2 GROUP BY o_orderkey),
     ob AS (
  SELECT o_orderkey AS ok2, MAX(o_shippriority) AS mp, COUNT(*) AS n2
  FROM orders WHERE o_shippriority > 0 GROUP BY o_orderkey)
SELECT l.l_linenumber, COUNT(*) AS cnt, SUM(oa.n) AS sn,
       COUNT(ob.mp) AS mb, SUM(ob.mp) AS smp
FROM lineitem AS l
JOIN oa ON oa.ok = l.l_orderkey
LEFT JOIN ob ON ob.ok2 = l.l_orderkey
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
SELECT l.l_linenumber, COUNT(*) AS cnt, SUM(oa.n) AS sn,
       COUNT(ob.mp) AS mb, SUM(ob.mp) AS smp
FROM lineitem AS l
JOIN oa ON oa.ok = l.l_orderkey
LEFT JOIN ob ON ob.ok2 = l.l_orderkey
GROUP BY l.l_linenumber|

# cb-17: a local table with a wide VARCHAR column.  1500 rows; tag is
# 900 'w' and the 3-digit (id - 1) DIV 150, so 10 tags of 150 rows;
# v = MOD(id, 7).  wa (id <= 1200) has tags 000..007, wb (id > 300)
# tags 002..009, so the parent rows of tags 008/009 miss the middle and
# those of 000/001 the leaf.
--disable_query_log
--disable_warnings
CREATE TABLE cbw (
  id  INT NOT NULL,
  tag VARCHAR(1000) NOT NULL,
  v   INT NOT NULL,
  PRIMARY KEY USING HASH (id)
) ENGINE=NDB DEFAULT CHARSET=latin1|
INSERT INTO cbw
  SELECT o_orderkey,
         CONCAT(REPEAT('w', 900), LPAD((o_orderkey - 1) DIV 150, 3, '0')),
         MOD(o_orderkey, 7)
  FROM orders|
--enable_warnings
--enable_query_log

--echo
--echo === cb-17: a wide VARCHAR GROUP BY key on the middle, fragmented reply ===
let $QUERY=
WITH wa AS (
  SELECT tag AS tg, COUNT(*) AS n, SUM(v) AS sv
  FROM cbw WHERE id <= 1200 GROUP BY tag),
     wb AS (
  SELECT tag AS tg2, MAX(v) AS mv, COUNT(*) AS n2
  FROM cbw WHERE id > 300 GROUP BY tag)
SELECT wa.tg, COUNT(*) AS cnt, SUM(wa.n) AS sn, SUM(wa.sv) AS ssv,
       MAX(wb.mv) AS mmv, SUM(wb.n2) AS sn2
FROM cbw AS p
JOIN wa ON wa.tg = p.tag
JOIN wb ON wb.tg2 = p.tag
GROUP BY wa.tg;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH wa AS (
  SELECT tag AS tg, COUNT(*) AS n, SUM(v) AS sv
  FROM cbw WHERE id <= 1200 GROUP BY tag),
     wb AS (
  SELECT tag AS tg2, MAX(v) AS mv, COUNT(*) AS n2
  FROM cbw WHERE id > 300 GROUP BY tag)
SELECT wa.tg, COUNT(*) AS cnt, SUM(wa.n) AS sn, SUM(wa.sv) AS ssv,
       MAX(wb.mv) AS mmv, SUM(wb.n2) AS sn2
FROM cbw AS p
JOIN wa ON wa.tg = p.tag
JOIN wb ON wb.tg2 = p.tag
GROUP BY wa.tg|

--disable_query_log
DROP TABLE cbw|
--enable_query_log

DELIMITER ;|

--source suite/ronsql_cte/include/cte_drop.inc
