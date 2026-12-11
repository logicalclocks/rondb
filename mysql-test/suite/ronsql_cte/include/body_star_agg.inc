# body_star_agg.inc — star and snowflake joins with pushed aggregation
# (pushdown_join_aggregation/star_schema_chain_plan.md Phase 1a, 2(a),
# 2(b), 2(c) and 3), data-driven suite.
#
# A pushed join aggregation has one aggregating table, the last one, and
# it reads other tables only through its tree ancestors.  In a star every
# dimension takes its key from the fact table, so the dimensions were
# siblings and RonSQL refused an aggregation that read more than one of
# them (TPC-H Q9).  For aggregate queries the planner now chains the PK
# and unique-key lookups in FROM order (QueryPlanner::chainForAggregation):
# each one hangs below the previous lookup and keeps its key source.
# EXPLAIN greps are fatal from the first record; they pin the chain
# ("<- previous alias").
#
# Phase 2(a): an INNER or LEFT index scan written after lookups joins the
# chain the same way.  It hangs below the last lookup and keeps its key source, so the
# lookups are read once for each row above them and not once for each row
# of the scan, and an aggregation below the scan reads them (TPC-H Q9
# written part, partsupp, supplier, nation, lineitem, orders).
#
# Phase 2(b): an INNER or LEFT lookup written after an INNER index scan
# and keyed from above it hangs below the scan, so the aggregation reads
# the scan (customer, orders, nation).  The lookup then runs once for each
# row of the scan.  Every such lookup moves, also one the aggregation
# does not read (decision (a) of the plan).
#
# Phase 2(c): an INNER or LEFT index scan written after an INNER index
# scan and keyed from above it hangs below the scan too (customer,
# orders, sa_evt), and scans its range once for each row of the scan.
#
# Phase 3: an INNER or LEFT lookup written after an INNER CTE lookup and
# keyed from above it hangs below the CTE lookup, so the aggregation reads
# the CTE (customer, CTE, nation).  Second half: an INNER or LEFT CTE
# lookup written after INNER lookups or CTE lookups and keyed from above
# them hangs below them too (customer, nation, CTE), unless that keeps a
# later table off the chain, which would then be beside it (sa-38, sa-39).
#
# Phase 4: the body of an aggregating CTE is chained the same way (sa-40
# to sa-48, each move of the phases above in a body; the plan pins are on
# the body's plan), also when its root is a CTE (sa-49, sa-50, and bs-18
# to bs-20 of batch_size_cte_scan_cases.inc).
#
# Local tables:
#   sa_partsupp: (ps_partkey, ps_suppkey) hash PK, the pairs of part x
#                supplier with MOD(partkey + suppkey, 4) <> 0, so the
#                INNER join removes a quarter of the lineitems.  An
#                ordered index on ps_partkey for the scan from part
#   sa_dim:      d_code 1..40 (hash PK) with a unique hash index on d_alt
#                (= d_code); suppliers 41..50 have no row, so a LEFT JOIN
#                NULL-extends them and an INNER join removes them
#   sa_cut:      a row for the nations 0..19 with cu_day 0..4, so an INNER
#                join removes the customers of five nations
#   sa_evt:      a row for each order: e_cust, e_day 0..6 and e_val, with
#                an ordered index on (e_cust, e_day)
#   sa_wide:     a row for each nation with two CHAR(60) columns in
#                utf8mb4, 240 bytes each in every row
#   lineitem gets an ordered index on (l_partkey, l_suppkey) for the scan
#   from sa_partsupp
#
# Case map (sa-N):
#   1  star: lineitem -> part, orders; GROUP BY a column of each
#   2  Q9 shape: l -> p -> o -> s -> ps (two keys from l) -> n, a SUM over
#      columns of l and ps, GROUP BY columns of n and o, a filter on p
#   3  snowflake: l -> s -> p -> n -> r, where n is keyed from s with an
#      unrelated dimension (p, filtered) in between
#   4  a dimension reached through a unique index (UNIQUE_LOOKUP)
#   5  LEFT JOIN dimension last, read by the aggregation (NULL group)
#   6  filtering INNER dimension the aggregation does not read.  Phase 1a
#      chains p above o.  Before it, p was a sibling of the leaf o, but
#      DBSPJ runs the INNER lookups of a scan query in sequence, p before
#      o, so the filter held then too (plan §1.1)
#   7  EXPLAIN pins on the sa-2 chain
#   8  index scan last below one lookup: c -> n -> o, where o is keyed
#      from c; the aggregation on o reads n
#   9  two lookups in between, the second one filtered: c -> n -> r -> o
#   10 Q9 with partsupp first: p -> ps -> s -> n -> l -> o, where l takes
#      both keys from ps and the aggregation runs on a lookup below l.
#      The same join as sa-2 in another order, so the same rows
#   11 LEFT JOIN index scan last below a lookup: customers without a
#      matching order count in COUNT(*) and not in COUNT(o_orderkey)
#   12 filtering lookup the aggregation does not read, before the scan.
#      This ran before Phase 2(a), with n and o beside each other
#   13 a range bound on the scan from a lookup on the chain: the scan is
#      keyed from c and bounded from k, which it hangs below
#   14 EXPLAIN pins on the chains of sa-8, sa-10 and sa-13
#   15 a LEFT lookup in the chain and a LEFT lookup keyed from it.
#      sa_dim has no row for the suppliers 41..50: their lineitems give a
#      row with the brand of their part and a NULL s2 key, since the
#      NULL-extended row of the aggregation reads part, a matched lookup
#      above the table without a row.  Before the fix of
#      Dbspj::appendFromParent (RONDB-1124) that brand was NULL.  part is
#      filtered, so an INNER lookup above the LEFT one removes rows, which
#      must get no NULL-extended row
#   16 the same with a LEFT index scan in the chain: the customers without
#      a matching order give a row with the name of their nation and a
#      NULL c2 key.  (The table is small: the scan takes one batch.  The
#      batches of such a scan are in testJoinAggScanBelowLookup C3, C4.)
#   17 a CTE lookup beside the chain while the scan moves below nation.
#      oc has a row for the customers 101..300, so the join with it
#      removes a third of the customers.  Before the fix of
#      Dbspj::buildExecPlan (RONDB-1124) it removed none: 60 orders a
#      nation where MySQL has 40
#   18 wide GROUP BY columns from a lookup above the scan.  The scan of
#      orders gets a block of the values it takes from its parents with
#      every range, one for each customer: the two columns of sa_wide,
#      127 words.  300 customers in one batch are 38,100 words, more
#      than the 32768 DBTUP takes for one scan request (error 874, as
#      TPC-H Q10 with orders first gave).  The NDB API gives the scan
#      above a batch whose blocks fit, here 225 customers
#   19 NOT EXISTS with an INNER lookup the aggregation does not read.
#      Written to reach the tree of testJoinAggScanBelowLookup X1 (an
#      anti-join scan beside an INNER lookup that reads nothing, whose
#      rows did not come back to DBSPJ to start the scan; fixed in
#      Dbspj::parseDA).  It does not: with a join in the main query
#      RonSQL runs the NOT EXISTS as NOT IN over a subquery that runs
#      first, and the lookup is the aggregating table.  The EXPLAIN pins
#      that plan, so that a change to an anti-join here is seen
#   20 Phase 2(b), was the rejection sa-P2: c -> o -> n, where n is keyed
#      from c and the aggregation on n reads o
#   21 Phase 2(b), was the rejection sa-P3: sa-20 with a filter on the
#      scan and an aggregation that reads only c and n.  Refused by G1
#      from 2026-12-10; before that it gave 60 customers a region where
#      mysqld has 40, since DBSPJ never ran the scan beside the lookup leaf
#   22 Phase 2(b), a lookup the aggregation does not read: c -> o -> k ->
#      e, where k is keyed from c and e from o.  Before Phase 2(b) k stayed
#      beside the scan, c -> {o -> e, k}: the tree of
#      testJoinAggScanBelowLookup X1 one level deeper, an INNER lookup
#      that reads nothing beside the scan that the execution plan starts
#      after it (fixed in Dbspj::parseDA, d153e6d12f3)
#   23 the tree of sa-22 before Phase 2(b), which RonSQL still makes when
#      the scan is LEFT: c -> {o (LEFT) -> e (LEFT), k}.  Customers 1..40
#      are the clerk of some orders, the other customers of k's nations
#      give a NULL-extended row
#   24 Phase 2(c), was the rejection sa-P4: c -> o -> e, where the scan
#      leaf e is keyed from c and moves below the scan o, so each sa_evt
#      row counts once for each of the customer's three orders.  Refused
#      by G1 from 2026-12-10; before that it gave 1500 rows where mysqld
#      has 4500
#   25 Phase 2(c) with a LEFT scan: orders o2 by o_clerk below the scan
#      of orders by o_custkey.  Customers 41..300 are no order's clerk and
#      give a NULL-extended row for each of their five orders
#   26 Phase 2(b) and 2(c): c -> o -> e -> n, a lookup leaf keyed from c
#      below the moved scan e
#   27 Phase 3: c -> oc -> k -> n, a LEFT lookup keyed from c below an
#      INNER CTE lookup and a LEFT lookup leaf keyed from it, reading the
#      CTE (testCteNdbApiOuterJoin Test 16)
#   28 Phase 3 with a single-group CTE, whose lookups go one per row
#   29 Phase 3, second half: c -> n -> oc, the CTE lookup keyed from c
#      below nation, the leaf reading nation (testCteNdbApiOuterJoin
#      Test 18)
#   30 sa-29 with the CTE lookup LEFT
#   31 c -> oc -> n -> os, nation between two CTE lookups that plan()
#      chained (Test 19)
#   32 sa-31 with os LEFT
#   33 c -> n -> oc -> r, a lookup below the moved CTE lookup (Test 20)
#   34 c -> n -> oc (LEFT) -> c2 (LEFT), keyed from the CTE lookup's output
#      (Test 20)
#   35 sa-30 with a single-group CTE, one lookup per row (Test 21)
#   36 o -> c -> ow, the CTE lookup keyed from the root on the nullable
#      o_clerk: a NULL key removes the order
#   37 sa-36 with the CTE lookup LEFT: a NULL key gives a NULL-extended row
#   38 sa-17's tables pinned: the CTE lookup stays beside the chain, since
#      the scan written after it could not follow it
#   39 sa-31 with nation LEFT: nation stays below customer, since os could
#      not follow it
#   40 Phase 4, was the rejection sa-P7: sa-21's tables in a CTE body,
#      c -> o -> n, nation keyed from c below the scan of orders (2(b))
#   41 a body with lookups only: o -> c -> cl, cl keyed on the nullable
#      o_clerk below c, the body's aggregation on cl grouping by c (1a)
#   42 o -> c -> s (LEFT), supplier keyed on o_custkey below c, a key
#      without a row for the customers above 50 (1a, LEFT leaf)
#   43 c -> n -> o, the scan of orders keyed from c below nation (2(a))
#   44 c -> n -> o (LEFT), the LEFT scan of orders by o_clerk below nation
#      (2(a)): customers 41..300 are no order's clerk
#   45 c -> o -> e, the scan of sa_evt keyed from c below the scan of
#      orders (2(c))
#   46 c -> oc -> n, nation below a CTE lookup (3), one lookup per row in a
#      body
#   47 c -> n -> oc, the CTE lookup below nation (3, second half)
#   48 c -> o -> s (LEFT) -> n (LEFT, keyed from s): a LEFT lookup moved
#      below a scan, in the middle, its NULL rows from DBSPJ's sweep
#      (testCteNdbApiOuterJoin Test 27)
#   49 a -> o2 -> s -> c -> nt in a body whose WHERE binds the key of
#      the CTE a: the root reads one group (lookupCte), and customer,
#      keyed from orders, moves below supplier (1a)
#   50 a -> o2 -> oc -> c -> nt in a body that scans the CTE a: customer,
#      keyed from orders, moves below the lookup of the CTE oc, which
#      goes one per row below a CTE scan (3)
#   P1 rejection: a LEFT JOIN in the middle stops the chain, and the
#      aggregation reads a dimension after it (put LEFT JOINs last)
#   P6 rejection: an index scan does not move below a LEFT lookup
#   P5: guard G1 (plan §4.1).  A scan beside the path to the last
#      table is not joined as SQL joins it, even when the aggregation
#      reads none of its columns: beside a lookup leaf DBSPJ never runs
#      it, beside a scan leaf the leaf is not multiplied by its rows.
#      These ran with wrong results until G1 (2026-12-10: P5 1500 rows
#      where mysqld has 7730)
#   P5 rejection: sa-24 with a LEFT index scan (stays refused: the leaf
#      cannot move below a LEFT op)

--source include/have_ndb.inc
--disable_warnings
call mtr.add_suppression("Schema dist coordinator detected timeout");
call mtr.add_suppression("Participant timeout");
--enable_warnings
--let $strict_diff=yes
--source suite/ronsql_cte/include/cte_schema.inc
--source suite/ronsql_cte/include/cte_data.inc

--disable_query_log
--disable_warnings
CREATE TABLE sa_partsupp (
  ps_partkey    INT NOT NULL,
  ps_suppkey    INT NOT NULL,
  ps_supplycost INT NOT NULL,
  PRIMARY KEY USING HASH (ps_partkey, ps_suppkey)
) ENGINE=NDB;
CREATE TABLE sa_dim (
  d_code  INT NOT NULL,
  d_alt   INT NOT NULL,
  d_label CHAR(8) NOT NULL,
  PRIMARY KEY USING HASH (d_code),
  UNIQUE KEY uk_sa_dim_alt (d_alt) USING HASH
) ENGINE=NDB;
INSERT INTO sa_partsupp
  SELECT p.p_partkey, s.s_suppkey, MOD(p.p_partkey * 7 + s.s_suppkey, 90) + 10
  FROM part p, supplier s
  WHERE MOD(p.p_partkey + s.s_suppkey, 4) <> 0;
INSERT INTO sa_dim
  SELECT s_suppkey, s_suppkey,
         ELT(MOD(s_suppkey, 4) + 1, 'red', 'green', 'blue', 'grey')
  FROM supplier WHERE s_suppkey <= 40;
CREATE INDEX idx_sa_ps_partkey ON sa_partsupp (ps_partkey);
CREATE INDEX idx_sa_l_part_supp ON lineitem (l_partkey, l_suppkey);
CREATE TABLE sa_cut (
  cu_nation TINYINT NOT NULL,
  cu_day    INT NOT NULL,
  PRIMARY KEY USING HASH (cu_nation)
) ENGINE=NDB;
CREATE TABLE sa_evt (
  e_id   INT NOT NULL,
  e_cust INT NOT NULL,
  e_day  INT NOT NULL,
  e_val  INT NOT NULL,
  PRIMARY KEY USING HASH (e_id)
) ENGINE=NDB;
CREATE INDEX idx_sa_evt_cust_day ON sa_evt (e_cust, e_day);
INSERT INTO sa_cut
  SELECT n_nationkey, MOD(n_nationkey, 5) FROM nation WHERE n_nationkey < 20;
INSERT INTO sa_evt
  SELECT o_orderkey, o_custkey, MOD(o_orderkey, 7), o_orderkey FROM orders;
CREATE TABLE sa_wide (
  w_nation TINYINT NOT NULL,
  w_first  CHAR(60) CHARACTER SET utf8mb4 NOT NULL,
  w_second CHAR(60) CHARACTER SET utf8mb4 NOT NULL,
  PRIMARY KEY USING HASH (w_nation)
) ENGINE=NDB;
INSERT INTO sa_wide
  SELECT n_nationkey, CONCAT('first text of ', n_name),
         CONCAT('second text of ', n_name)
  FROM nation;
--enable_warnings
--enable_query_log

DELIMITER |;

--echo
--echo === sa-1: star, GROUP BY a column of two dimensions ===
let $QUERY=
SELECT p.p_brand, o.o_orderstatus, COUNT(*) AS cnt, SUM(l.l_quantity) AS qty
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
GROUP BY p.p_brand, o.o_orderstatus;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT p.p_brand, o.o_orderstatus, COUNT(*) AS cnt, SUM(l.l_quantity) AS qty
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
GROUP BY p.p_brand, o.o_orderstatus|

--echo
--echo === sa-2: TPC-H Q9 shape ===
let $QUERY=
SELECT n.n_name, o.o_orderstatus,
       SUM(l.l_quantity * ps.ps_supplycost) AS amount, COUNT(*) AS cnt
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
JOIN supplier AS s ON s.s_suppkey = l.l_suppkey
JOIN sa_partsupp AS ps ON ps.ps_partkey = l.l_partkey
                      AND ps.ps_suppkey = l.l_suppkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
WHERE p.p_size < 30
GROUP BY n.n_name, o.o_orderstatus;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT n.n_name, o.o_orderstatus,
       SUM(l.l_quantity * ps.ps_supplycost) AS amount, COUNT(*) AS cnt
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
JOIN supplier AS s ON s.s_suppkey = l.l_suppkey
JOIN sa_partsupp AS ps ON ps.ps_partkey = l.l_partkey
                      AND ps.ps_suppkey = l.l_suppkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
WHERE p.p_size < 30
GROUP BY n.n_name, o.o_orderstatus|

--echo
--echo === sa-3: snowflake with an unrelated dimension in between ===
let $QUERY=
SELECT r.r_name, COUNT(*) AS cnt, SUM(l.l_quantity) AS qty
FROM lineitem AS l
JOIN supplier AS s ON s.s_suppkey = l.l_suppkey
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
JOIN region AS r ON r.r_regionkey = n.n_regionkey
WHERE p.p_size > 10
GROUP BY r.r_name;|
--source suite/ronsql/include/ronsql_compare.inc
--let $EXPLAIN_FILE=$MYSQL_TMP_DIR/expl_sa_3.out
let $QUERY=
SELECT r.r_name, COUNT(*) AS cnt, SUM(l.l_quantity) AS qty
FROM lineitem AS l
JOIN supplier AS s ON s.s_suppkey = l.l_suppkey
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
JOIN region AS r ON r.r_regionkey = n.n_regionkey
WHERE p.p_size > 10
GROUP BY r.r_name;|
--source suite/ronsql/include/ronsql_explain.inc
--exec grep -qF 'PK_LOOKUP part AS p  <- s' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP nation AS n  <- p' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP region AS r  <- n' $EXPLAIN_FILE
--remove_file $EXPLAIN_FILE
--echo == Expected result ==
--sorted_result
SELECT r.r_name, COUNT(*) AS cnt, SUM(l.l_quantity) AS qty
FROM lineitem AS l
JOIN supplier AS s ON s.s_suppkey = l.l_suppkey
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
JOIN region AS r ON r.r_regionkey = n.n_regionkey
WHERE p.p_size > 10
GROUP BY r.r_name|

--echo
--echo === sa-4: dimension through a unique index ===
let $QUERY=
SELECT d.d_label, o.o_orderstatus, COUNT(*) AS cnt
FROM lineitem AS l
JOIN sa_dim AS d ON d.d_alt = l.l_suppkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
GROUP BY d.d_label, o.o_orderstatus;|
--source suite/ronsql/include/ronsql_compare.inc
--let $EXPLAIN_FILE=$MYSQL_TMP_DIR/expl_sa_4.out
let $QUERY=
SELECT d.d_label, o.o_orderstatus, COUNT(*) AS cnt
FROM lineitem AS l
JOIN sa_dim AS d ON d.d_alt = l.l_suppkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
GROUP BY d.d_label, o.o_orderstatus;|
--source suite/ronsql/include/ronsql_explain.inc
--exec grep -qF 'UNIQUE_LOOKUP sa_dim AS d  <- l' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP orders AS o  <- d' $EXPLAIN_FILE
--remove_file $EXPLAIN_FILE
--echo == Expected result ==
--sorted_result
SELECT d.d_label, o.o_orderstatus, COUNT(*) AS cnt
FROM lineitem AS l
JOIN sa_dim AS d ON d.d_alt = l.l_suppkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
GROUP BY d.d_label, o.o_orderstatus|

--echo
--echo === sa-5: LEFT JOIN dimension last, read by the aggregation ===
let $QUERY=
SELECT p.p_brand, d.d_label, COUNT(*) AS cnt
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
LEFT JOIN sa_dim AS d ON d.d_code = l.l_suppkey
GROUP BY p.p_brand, d.d_label;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT p.p_brand, d.d_label, COUNT(*) AS cnt
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
LEFT JOIN sa_dim AS d ON d.d_code = l.l_suppkey
GROUP BY p.p_brand, d.d_label|

--echo
--echo === sa-6: filtering INNER dimension the aggregation does not read ===
let $QUERY=
SELECT o.o_orderstatus, COUNT(*) AS cnt, SUM(l.l_quantity) AS qty
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
WHERE p.p_size < 10
GROUP BY o.o_orderstatus;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT o.o_orderstatus, COUNT(*) AS cnt, SUM(l.l_quantity) AS qty
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
WHERE p.p_size < 10
GROUP BY o.o_orderstatus|

--echo
--echo === sa-7: EXPLAIN pins the sa-2 chain ===
--let $EXPLAIN_FILE=$MYSQL_TMP_DIR/expl_sa_7.out
let $QUERY=
SELECT n.n_name, o.o_orderstatus,
       SUM(l.l_quantity * ps.ps_supplycost) AS amount, COUNT(*) AS cnt
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
JOIN supplier AS s ON s.s_suppkey = l.l_suppkey
JOIN sa_partsupp AS ps ON ps.ps_partkey = l.l_partkey
                      AND ps.ps_suppkey = l.l_suppkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
WHERE p.p_size < 30
GROUP BY n.n_name, o.o_orderstatus;|
--source suite/ronsql/include/ronsql_explain.inc
--exec grep -qF 'PK_LOOKUP part AS p  <- l' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP orders AS o  <- p' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP supplier AS s  <- o' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP sa_partsupp AS ps  <- s' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP nation AS n  <- ps' $EXPLAIN_FILE
--exec grep -qF '** Aggregation leaf **' $EXPLAIN_FILE
--remove_file $EXPLAIN_FILE

--echo
--echo === sa-8: index scan last, below a lookup that the aggregation reads ===
let $QUERY=
SELECT n.n_name, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_name;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT n.n_name, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_name|

--echo
--echo === sa-9: two lookups between the scan and its key source ===
let $QUERY=
SELECT r.r_name, n.n_name, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN region AS r ON r.r_regionkey = n.n_regionkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
WHERE r.r_regionkey < 2
GROUP BY r.r_name, n.n_name;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT r.r_name, n.n_name, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN region AS r ON r.r_regionkey = n.n_regionkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
WHERE r.r_regionkey < 2
GROUP BY r.r_name, n.n_name|

--echo
--echo === sa-10: TPC-H Q9 shape with partsupp first ===
let $QUERY=
SELECT n.n_name, o.o_orderstatus,
       SUM(l.l_quantity * ps.ps_supplycost) AS amount, COUNT(*) AS cnt
FROM part AS p
JOIN sa_partsupp AS ps ON ps.ps_partkey = p.p_partkey
JOIN supplier AS s ON s.s_suppkey = ps.ps_suppkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
JOIN lineitem AS l ON l.l_partkey = ps.ps_partkey
                  AND l.l_suppkey = ps.ps_suppkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
WHERE p.p_size < 30
GROUP BY n.n_name, o.o_orderstatus;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT n.n_name, o.o_orderstatus,
       SUM(l.l_quantity * ps.ps_supplycost) AS amount, COUNT(*) AS cnt
FROM part AS p
JOIN sa_partsupp AS ps ON ps.ps_partkey = p.p_partkey
JOIN supplier AS s ON s.s_suppkey = ps.ps_suppkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
JOIN lineitem AS l ON l.l_partkey = ps.ps_partkey
                  AND l.l_suppkey = ps.ps_suppkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
WHERE p.p_size < 30
GROUP BY n.n_name, o.o_orderstatus|

--echo
--echo === sa-11: LEFT JOIN index scan last, below a lookup ===
let $QUERY=
SELECT n.n_name, COUNT(*) AS cnt, COUNT(o.o_orderkey) AS matched,
       SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
LEFT JOIN orders AS o ON o.o_custkey = c.c_custkey
                     AND o.o_orderkey > 1300
GROUP BY n.n_name;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT n.n_name, COUNT(*) AS cnt, COUNT(o.o_orderkey) AS matched,
       SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
LEFT JOIN orders AS o ON o.o_custkey = c.c_custkey
                     AND o.o_orderkey > 1300
GROUP BY n.n_name|

--echo
--echo === sa-12: filtering lookup the aggregation does not read, before the scan ===
let $QUERY=
SELECT c.c_mktsegment, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
WHERE n.n_regionkey = 2
GROUP BY c.c_mktsegment;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT c.c_mktsegment, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
WHERE n.n_regionkey = 2
GROUP BY c.c_mktsegment|

--echo
--echo === sa-13: range bound on the scan from a lookup on the chain ===
let $QUERY=
SELECT k.cu_day, COUNT(*) AS cnt, SUM(e.e_val) AS valsum
FROM customer AS c
JOIN sa_cut AS k ON k.cu_nation = c.c_nationkey
JOIN sa_evt AS e ON e.e_cust = c.c_custkey
WHERE e.e_day >= k.cu_day
GROUP BY k.cu_day;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT k.cu_day, COUNT(*) AS cnt, SUM(e.e_val) AS valsum
FROM customer AS c
JOIN sa_cut AS k ON k.cu_nation = c.c_nationkey
JOIN sa_evt AS e ON e.e_cust = c.c_custkey
WHERE e.e_day >= k.cu_day
GROUP BY k.cu_day|

--echo
--echo === sa-14: EXPLAIN pins the chains of sa-8, sa-10 and sa-13 ===
--let $EXPLAIN_FILE=$MYSQL_TMP_DIR/expl_sa_14_8.out
let $QUERY=
SELECT n.n_name, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_name;|
--source suite/ronsql/include/ronsql_explain.inc
--exec grep -qF 'PK_LOOKUP nation AS n  <- c' $EXPLAIN_FILE
--exec grep -qF 'INDEX_SCAN orders AS o  <- n' $EXPLAIN_FILE
--exec grep -qF '** Aggregation leaf **' $EXPLAIN_FILE
--remove_file $EXPLAIN_FILE
--let $EXPLAIN_FILE=$MYSQL_TMP_DIR/expl_sa_14_10.out
let $QUERY=
SELECT n.n_name, o.o_orderstatus,
       SUM(l.l_quantity * ps.ps_supplycost) AS amount, COUNT(*) AS cnt
FROM part AS p
JOIN sa_partsupp AS ps ON ps.ps_partkey = p.p_partkey
JOIN supplier AS s ON s.s_suppkey = ps.ps_suppkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
JOIN lineitem AS l ON l.l_partkey = ps.ps_partkey
                  AND l.l_suppkey = ps.ps_suppkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
WHERE p.p_size < 30
GROUP BY n.n_name, o.o_orderstatus;|
--source suite/ronsql/include/ronsql_explain.inc
--exec grep -qF 'INDEX_SCAN sa_partsupp AS ps  <- p' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP supplier AS s  <- ps' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP nation AS n  <- s' $EXPLAIN_FILE
--exec grep -qF 'INDEX_SCAN lineitem AS l  <- n' $EXPLAIN_FILE
--exec grep -qF 'PK_LOOKUP orders AS o  <- l' $EXPLAIN_FILE
--remove_file $EXPLAIN_FILE
--let $EXPLAIN_FILE=$MYSQL_TMP_DIR/expl_sa_14_13.out
let $QUERY=
SELECT k.cu_day, COUNT(*) AS cnt, SUM(e.e_val) AS valsum
FROM customer AS c
JOIN sa_cut AS k ON k.cu_nation = c.c_nationkey
JOIN sa_evt AS e ON e.e_cust = c.c_custkey
WHERE e.e_day >= k.cu_day
GROUP BY k.cu_day;|
--source suite/ronsql/include/ronsql_explain.inc
--exec grep -qF 'PK_LOOKUP sa_cut AS k  <- c' $EXPLAIN_FILE
--exec grep -qF 'INDEX_SCAN sa_evt AS e  <- k' $EXPLAIN_FILE
--remove_file $EXPLAIN_FILE

--echo
--echo === sa-15: LEFT lookup in the chain below a filtered INNER lookup ===
let $QUERY=
SELECT p.p_brand, s2.s_nationkey, COUNT(*) AS cnt,
       COUNT(d.d_code) AS matched
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
LEFT JOIN sa_dim AS d ON d.d_code = l.l_suppkey
LEFT JOIN supplier AS s2 ON s2.s_suppkey = d.d_alt
WHERE p.p_size < 30
GROUP BY p.p_brand, s2.s_nationkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT p.p_brand, s2.s_nationkey, COUNT(*) AS cnt,
       COUNT(d.d_code) AS matched
FROM lineitem AS l
JOIN part AS p ON p.p_partkey = l.l_partkey
LEFT JOIN sa_dim AS d ON d.d_code = l.l_suppkey
LEFT JOIN supplier AS s2 ON s2.s_suppkey = d.d_alt
WHERE p.p_size < 30
GROUP BY p.p_brand, s2.s_nationkey|

--echo
--echo === sa-16: LEFT index scan in the chain, a LEFT lookup keyed from it ===
let $QUERY=
SELECT n.n_name, c2.c_nationkey, COUNT(*) AS cnt,
       COUNT(o.o_orderkey) AS matched
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
LEFT JOIN orders AS o ON o.o_custkey = c.c_custkey
                     AND o.o_orderkey > 1300
LEFT JOIN customer AS c2 ON c2.c_custkey = o.o_custkey
GROUP BY n.n_name, c2.c_nationkey;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT n.n_name, c2.c_nationkey, COUNT(*) AS cnt,
       COUNT(o.o_orderkey) AS matched
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
LEFT JOIN orders AS o ON o.o_custkey = c.c_custkey
                     AND o.o_orderkey > 1300
LEFT JOIN customer AS c2 ON c2.c_custkey = o.o_custkey
GROUP BY n.n_name, c2.c_nationkey|

--echo
--echo === sa-17: CTE lookup beside the chain, the scan moved below the lookup ===
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey)
SELECT n.n_name, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN oc ON oc.ck = c.c_custkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_name;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey)
SELECT n.n_name, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN oc ON oc.ck = c.c_custkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_name|

--echo
--echo === sa-18: wide GROUP BY columns from a lookup above the scan ===
let $QUERY=
SELECT w.w_first, w.w_second, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN sa_wide AS w ON w.w_nation = c.c_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY w.w_first, w.w_second;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT w.w_first, w.w_second, COUNT(*) AS cnt, SUM(o.o_orderkey) AS keysum
FROM customer AS c
JOIN sa_wide AS w ON w.w_nation = c.c_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY w.w_first, w.w_second|

--echo
--echo === sa-19: NOT EXISTS with an INNER lookup the aggregation does not read ===
# sa_cut removes the customers of nations 20..24, and NOT EXISTS the
# customers 1..40, who are the clerk of some order: 205 customers.
let $explain_greps=
Root access: decided at execution, after the subqueries run
[INNER] PK_LOOKUP sa_cut AS k  <- c|
let $QUERY=
SELECT c.c_mktsegment, COUNT(*) AS cnt, SUM(c.c_custkey) AS cs
FROM customer AS c
JOIN sa_cut AS k ON k.cu_nation = c.c_nationkey
WHERE NOT EXISTS (SELECT * FROM orders WHERE o_clerk = c_custkey)
GROUP BY c.c_mktsegment;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-20: lookup below an INNER index scan, the aggregation reads the scan ===
# Was the rejection sa-P2.  nation is keyed from customer and written
# after orders; it hangs below orders, so the aggregation on nation reads
# o_shippriority.  Five orders a customer, 12 customers a nation.
let $explain_greps=
[INNER] INDEX_SCAN orders AS o  <- c
[INNER] PK_LOOKUP nation AS n  <- o
** Aggregation leaf **|
let $QUERY=
SELECT n.n_name, COUNT(*) AS cnt, SUM(o.o_shippriority) AS prio
FROM customer AS c
JOIN orders AS o ON o.o_custkey = c.c_custkey
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
GROUP BY n.n_name;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-21: lookup leaf below a filtered INNER index scan ===
# Was the rejection sa-P3.  Customers 101..300 have one order with
# o_orderkey > 1300; the aggregation reads only customer and nation.
let $explain_greps=
[INNER] INDEX_SCAN orders AS o  <- c
[INNER] PK_LOOKUP nation AS n  <- o|
let $QUERY=
SELECT n.n_regionkey, COUNT(*) AS cnt, SUM(c.c_custkey) AS cs
FROM customer AS c
JOIN orders AS o ON o.o_custkey = c.c_custkey
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
WHERE o.o_orderkey > 1300
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-22: a lookup the aggregation does not read moves below the scan ===
# sa_cut removes the customers of nations 20..24; for each of the other
# customers, each of its 5 orders meets the 5 sa_evt rows of the
# customer.  sa_evt is keyed from orders and moves below sa_cut.
let $explain_greps=
[INNER] INDEX_SCAN orders AS o  <- c
[INNER] PK_LOOKUP sa_cut AS k  <- o
[INNER] INDEX_SCAN sa_evt AS e  <- k|
let $QUERY=
SELECT e.e_day, COUNT(*) AS cnt, SUM(e.e_val) AS vs
FROM customer AS c
JOIN orders AS o ON o.o_custkey = c.c_custkey
JOIN sa_cut AS k ON k.cu_nation = c.c_nationkey
JOIN sa_evt AS e ON e.e_cust = o.o_custkey
GROUP BY e.e_day;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-23: an INNER lookup that reads nothing beside a LEFT scan branch ===
# sa-22 with orders and sa_evt LEFT, orders joined by o_clerk.  The
# lookup does not move below a LEFT scan, so it stays beside it, reads
# nothing, and the scan branch starts after it.  The first run
# (2026-12-10) gave COUNT(*) 12 too high a segment: the 60 customers of
# nations 20..24, which sa_cut removes, each got a NULL-extended row of
# orders (fixed in Dbspj::handleAggAncestorComplete).
let $explain_greps=
[INNER] PK_LOOKUP sa_cut AS k  <- c
[LEFT JOIN] INDEX_SCAN orders AS o  <- c
[LEFT JOIN] INDEX_SCAN sa_evt AS e  <- o|
let $QUERY=
SELECT c.c_mktsegment, COUNT(*) AS cnt, COUNT(e.e_val) AS ce,
       SUM(e.e_val) AS vs
FROM customer AS c
LEFT JOIN orders AS o ON o.o_clerk = c.c_custkey
JOIN sa_cut AS k ON k.cu_nation = c.c_nationkey
LEFT JOIN sa_evt AS e ON e.e_cust = o.o_custkey
GROUP BY c.c_mktsegment;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-24: scan leaf below an INNER index scan, keyed from above it ===
# Was the rejection sa-P4.  Three orders with o_orderkey > 600 for each
# customer: each of its five sa_evt rows counts three times (4500 rows).
let $explain_greps=
[INNER] INDEX_SCAN orders AS o  <- c
[INNER] INDEX_SCAN sa_evt AS e  <- o|
let $QUERY=
SELECT e.e_day, COUNT(*) AS cnt, SUM(e.e_val) AS vs
FROM customer AS c
JOIN orders AS o ON o.o_custkey = c.c_custkey
JOIN sa_evt AS e ON e.e_cust = c.c_custkey
WHERE o.o_orderkey > 600
GROUP BY e.e_day;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-25: LEFT scan leaf below an INNER index scan ===
# o2 is the orders whose clerk is the customer, keyed from customer and
# moved below the scan of the customer's orders.  Customers 1..40 are
# the clerk of 31 to 33 orders, the others give one NULL-extended row
# for each of their five orders.
let $explain_greps=
[INNER] INDEX_SCAN orders AS o  <- c
[LEFT JOIN] INDEX_SCAN orders AS o2  <- o|
let $QUERY=
SELECT c.c_mktsegment, COUNT(*) AS cnt, COUNT(o2.o_orderkey) AS c2,
       SUM(o2.o_orderkey) AS s2
FROM customer AS c
JOIN orders AS o ON o.o_custkey = c.c_custkey
LEFT JOIN orders AS o2 ON o2.o_clerk = c.c_custkey
GROUP BY c.c_mktsegment;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-26: lookup leaf below a scan moved below a scan ===
# Customers 101..300 have one order with o_orderkey > 1300; each of
# their five sa_evt rows meets nation, keyed from customer, moved below
# sa_evt (Phase 2(b)), which is moved below orders (Phase 2(c)).
let $explain_greps=
[INNER] INDEX_SCAN orders AS o  <- c
[INNER] INDEX_SCAN sa_evt AS e  <- o
[INNER] PK_LOOKUP nation AS n  <- e|
let $QUERY=
SELECT n.n_regionkey, COUNT(*) AS cnt, SUM(e.e_val) AS vs
FROM customer AS c
JOIN orders AS o ON o.o_custkey = c.c_custkey
JOIN sa_evt AS e ON e.e_cust = c.c_custkey
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
WHERE o.o_orderkey > 1300
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-27: LEFT lookups below an INNER CTE lookup, the leaf reads the CTE ===
# Phase 3, the shape of testCteNdbApiOuterJoin Test 16.  oc has a row
# for the customers 101..300, one order each with o_orderkey > 1300.
# sa_cut, keyed from customer, moves below the CTE lookup, and nation is
# keyed from sa_cut.  The 40 of those customers in the nations 20..24,
# which sa_cut lacks, make the NULL group, with oc.late read from the
# CTE lookup's row; the 100 customers without a row in oc give no row.
let $explain_greps=
[INNER] CTE_LOOKUP CTE:oc AS oc  <- c
[LEFT JOIN] PK_LOOKUP sa_cut AS k  <- oc
[LEFT JOIN] PK_LOOKUP nation AS n  <- k|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey)
SELECT n.n_regionkey, COUNT(*) AS cnt, COUNT(k.cu_day) AS cm,
       SUM(oc.late) AS sl
FROM customer AS c
JOIN oc ON oc.ck = c.c_custkey
LEFT JOIN sa_cut AS k ON k.cu_nation = c.c_nationkey
LEFT JOIN nation AS n ON n.n_nationkey = k.cu_nation
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-28: a lookup below an INNER single-group CTE lookup ===
# The CTE has one group, customer 42 with its 5 orders, and a constant
# owner, so its lookups go one per row, not in batches.  nation, keyed
# from customer, moves below it; customer 42 is in nation 17.
let $explain_greps=
[INNER] CTE_LOOKUP CTE:cf AS cf  <- c
[INNER] PK_LOOKUP nation AS n  <- cf|
let $QUERY=
WITH cf AS (SELECT o_custkey AS k, COUNT(*) AS m
            FROM orders WHERE o_custkey = 42 GROUP BY o_custkey)
SELECT n.n_name, COUNT(*) AS cnt, SUM(cf.m) AS sm
FROM customer AS c
JOIN cf ON cf.k = c.c_custkey
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
GROUP BY n.n_name;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-29: a CTE lookup below a lookup, the leaf reads the lookup ===
# Phase 3, second half, the shape of testCteNdbApiOuterJoin Test 18.  oc,
# keyed from customer, moves below nation, so the aggregation on the CTE
# reads nation.  Before, oc was nation's sibling and the query was refused.
# oc has a row for the customers 101..300, with the key of their one order
# above 1300, c_custkey + 1200: 40 customers a region.
let $explain_greps=
[INNER] PK_LOOKUP nation AS n  <- c
[INNER] CTE_LOOKUP CTE:oc AS oc  <- n|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late, SUM(o_orderkey) AS ks
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey)
SELECT n.n_regionkey, COUNT(*) AS cnt, SUM(oc.late) AS sl, SUM(oc.ks) AS sk
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN oc ON oc.ck = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-30: a LEFT CTE lookup below a lookup ===
# sa-29 with oc LEFT: the customers 1..100 give a NULL-extended row, 20
# of the 60 customers of each region.
let $explain_greps=
[LEFT JOIN] CTE_LOOKUP CTE:oc AS oc  <- n|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late, SUM(o_orderkey) AS ks
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey)
SELECT n.n_regionkey, COUNT(*) AS cnt, COUNT(oc.ck) AS cm, SUM(oc.ks) AS sk
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
LEFT JOIN oc ON oc.ck = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-31: a lookup between two CTE lookups ===
# testCteNdbApiOuterJoin Test 19.  plan() chains os below oc, both keyed
# from customer.  nation moves below oc and os below nation.  Before, os
# stayed below oc and nation beside them.  The two CTE lookups take their
# keys from the same customer column, each with a linked value of its own.
# os has a row for the customers 1..249, the priority of their order below
# 250, c_custkey mod 5: the customers 101..249 are in both.
let $explain_greps=
[INNER] CTE_LOOKUP CTE:oc AS oc  <- c
[INNER] PK_LOOKUP nation AS n  <- oc
[INNER] CTE_LOOKUP CTE:os AS os  <- n|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey),
     os AS (SELECT o_custkey AS ck, SUM(o_shippriority) AS sp
            FROM orders WHERE o_orderkey < 250 GROUP BY o_custkey)
SELECT n.n_regionkey, COUNT(*) AS cnt, SUM(oc.late) AS sl, SUM(os.sp) AS ssp
FROM customer AS c
JOIN oc ON oc.ck = c.c_custkey
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN os ON os.ck = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-32: a lookup between two CTE lookups, the second one LEFT ===
# sa-31 with os LEFT: the customers 250..300 give a NULL-extended row.
let $explain_greps=
[INNER] PK_LOOKUP nation AS n  <- oc
[LEFT JOIN] CTE_LOOKUP CTE:os AS os  <- n|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey),
     os AS (SELECT o_custkey AS ck, SUM(o_shippriority) AS sp
            FROM orders WHERE o_orderkey < 250 GROUP BY o_custkey)
SELECT n.n_regionkey, COUNT(*) AS cnt, COUNT(os.ck) AS cm, SUM(os.sp) AS ssp
FROM customer AS c
JOIN oc ON oc.ck = c.c_custkey
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
LEFT JOIN os ON os.ck = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-33: a CTE lookup below a lookup, a lookup below it ===
# testCteNdbApiOuterJoin Test 20 with an INNER CTE lookup.  oc moves below
# nation and region, keyed from nation, below oc; the aggregation on
# region reads oc and nation.
let $explain_greps=
[INNER] CTE_LOOKUP CTE:oc AS oc  <- n
[INNER] PK_LOOKUP region AS r  <- oc|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey)
SELECT r.r_name, COUNT(*) AS cnt, SUM(oc.late) AS sl, SUM(n.n_nationkey) AS sn
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN oc ON oc.ck = c.c_custkey
JOIN region AS r ON r.r_regionkey = n.n_regionkey
GROUP BY r.r_name;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-34: a LEFT CTE lookup below a lookup, a LEFT lookup keyed from it ===
# testCteNdbApiOuterJoin Test 20 with a LEFT CTE lookup.  c2 is keyed from
# oc's output, which is NULL in the NULL-extended row of the customers
# 1..100: a NULL key, so c2 gives a NULL-extended row too.
let $explain_greps=
[LEFT JOIN] CTE_LOOKUP CTE:oc AS oc  <- n
[LEFT JOIN] PK_LOOKUP customer AS c2  <- oc|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey)
SELECT n.n_regionkey, COUNT(*) AS cnt, COUNT(c2.c_custkey) AS cm,
       SUM(oc.late) AS sl
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
LEFT JOIN oc ON oc.ck = c.c_custkey
LEFT JOIN customer AS c2 ON c2.c_custkey = oc.ck
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-35: a LEFT single-group CTE lookup below a lookup ===
# testCteNdbApiOuterJoin Test 21.  cf has one group, customer 42 (region
# 2) with its 5 orders, and a constant owner, so its lookups go one per
# row; every other customer gives a NULL-extended row.
let $explain_greps=
[LEFT JOIN] CTE_LOOKUP CTE:cf AS cf  <- n|
let $QUERY=
WITH cf AS (SELECT o_custkey AS k, COUNT(*) AS m
            FROM orders WHERE o_custkey = 42 GROUP BY o_custkey)
SELECT n.n_regionkey, COUNT(*) AS cnt, COUNT(cf.k) AS cm, SUM(cf.m) AS sm
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
LEFT JOIN cf ON cf.k = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-36: a CTE lookup below a lookup, keyed on a nullable root column ===
# ow, keyed from the root on o_clerk, moves below customer.  o_clerk is
# NULL for every seventh order: a NULL key, for which DBSPJ sends no
# lookup, so the INNER join removes the order.  ow has a row for the
# customers 1..20, the clerks of 651 of the 1500 orders.
let $explain_greps=
[INNER] PK_LOOKUP customer AS c  <- o
[INNER] CTE_LOOKUP CTE:ow AS ow  <- c|
let $QUERY=
WITH ow AS (SELECT o_custkey AS ck, COUNT(*) AS m
            FROM orders WHERE o_orderkey <= 20 GROUP BY o_custkey)
SELECT c.c_mktsegment, COUNT(*) AS cnt, SUM(ow.m) AS sm
FROM orders AS o
JOIN customer AS c ON c.c_custkey = o.o_custkey
JOIN ow ON ow.ck = o.o_clerk
GROUP BY c.c_mktsegment;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-37: sa-36 with the CTE lookup LEFT ===
# The orders with a NULL clerk, as those whose clerk is above 20, give a
# NULL-extended row.
let $explain_greps=
[LEFT JOIN] CTE_LOOKUP CTE:ow AS ow  <- c|
let $QUERY=
WITH ow AS (SELECT o_custkey AS ck, COUNT(*) AS m
            FROM orders WHERE o_orderkey <= 20 GROUP BY o_custkey)
SELECT c.c_mktsegment, COUNT(*) AS cnt, COUNT(ow.ck) AS cm, SUM(ow.m) AS sm
FROM orders AS o
JOIN customer AS c ON c.c_custkey = o.o_custkey
LEFT JOIN ow ON ow.ck = o.o_clerk
GROUP BY c.c_mktsegment;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-38: the CTE lookup stays beside when the scan after it cannot follow ===
# sa-17's tables.  oc may move below nation, but the scan of orders does
# not move below a CTE lookup, so it would stay beside the chain and the
# aggregation on it could not read nation.  chainForAggregation keeps the tree
# in which orders is below nation and oc beside the chain.
let $explain_greps=
[INNER] CTE_LOOKUP CTE:oc AS oc  <- c
[INNER] INDEX_SCAN orders AS o  <- n|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey)
SELECT n.n_regionkey, COUNT(*) AS cnt, SUM(o.o_orderkey) AS ks
FROM customer AS c
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN oc ON oc.ck = c.c_custkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-39: a LEFT lookup between two CTE lookups stays beside them ===
# sa-31 with nation LEFT.  nation may move below oc, but os does not move
# below a LEFT lookup, so it would stay below oc, beside nation.  The tree
# before Phase 3 is kept: os below oc, nation below customer.  The
# aggregation does not read nation.
let $explain_greps=
[LEFT JOIN] PK_LOOKUP nation AS n  <- c
[INNER] CTE_LOOKUP CTE:os AS os  <- oc|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey),
     os AS (SELECT o_custkey AS ck, SUM(o_shippriority) AS sp
            FROM orders WHERE o_orderkey < 250 GROUP BY o_custkey)
SELECT COUNT(*) AS cnt, SUM(oc.late) AS sl, SUM(os.sp) AS ssp
FROM customer AS c
JOIN oc ON oc.ck = c.c_custkey
LEFT JOIN nation AS n ON n.n_nationkey = c.c_nationkey
JOIN os ON os.ck = c.c_custkey;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-40: Phase 4, nation below the scan of orders in a CTE body ===
# Was the rejection sa-P7: sa-21's tables in a CTE body.  The body is
# chained as the main query: nation, keyed from customer, moves below the
# scan of orders, so the body's aggregation runs on nation once for each
# order.  Before Phase 4 nation stayed beside the scan and G1 refused the
# body.  Every customer has 5 orders, keys c_custkey + 300 * j.
let $explain_greps=
[INNER] INDEX_SCAN orders AS o  <- c
[INNER] PK_LOOKUP nation AS n  <- o|
let $QUERY=
WITH sp7 AS (SELECT n.n_regionkey AS rk, COUNT(*) AS cnt,
                    SUM(o.o_orderkey) AS ks
             FROM customer AS c
             JOIN orders AS o ON o.o_custkey = c.c_custkey
             JOIN nation AS n ON n.n_nationkey = c.c_nationkey
             GROUP BY n.n_regionkey)
SELECT sp7.rk, sp7.cnt, sp7.ks FROM sp7;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-41: Phase 4, a lookup below a lookup in a CTE body ===
# cl, keyed from orders on o_clerk, moves below c, so the body's
# aggregation on cl groups by a column of c.  The orders with a NULL
# clerk (every seventh) send no lookup and drop out.
let $explain_greps=
[INNER] PK_LOOKUP customer AS c  <- o
[INNER] PK_LOOKUP customer AS cl  <- c|
let $QUERY=
WITH b AS (SELECT c.c_nationkey AS nk, COUNT(*) AS cnt,
                  SUM(cl.c_nationkey) AS scl
           FROM orders AS o
           JOIN customer AS c ON c.c_custkey = o.o_custkey
           JOIN customer AS cl ON cl.c_custkey = o.o_clerk
           GROUP BY c.c_nationkey)
SELECT b.nk, b.cnt, b.scl FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-42: Phase 4, a LEFT lookup below a lookup in a CTE body ===
# supplier, keyed from orders on o_custkey, moves below c.  The orders of
# the customers above 50 find no supplier and get a NULL-extended row.
let $explain_greps=
[LEFT JOIN] PK_LOOKUP supplier AS s  <- c|
let $QUERY=
WITH b AS (SELECT c.c_nationkey AS nk, COUNT(*) AS cnt,
                  COUNT(s.s_suppkey) AS ms, SUM(s.s_nationkey) AS sn
           FROM orders AS o
           JOIN customer AS c ON c.c_custkey = o.o_custkey
           LEFT JOIN supplier AS s ON s.s_suppkey = o.o_custkey
           GROUP BY c.c_nationkey)
SELECT b.nk, b.cnt, b.ms, b.sn FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-43: Phase 4, an index scan below a lookup in a CTE body ===
# sa-8 in a body: the scan of orders, keyed from customer, moves below
# nation and the body's aggregation on orders reads nation.
let $explain_greps=
[INNER] PK_LOOKUP nation AS n  <- c
[INNER] INDEX_SCAN orders AS o  <- n|
let $QUERY=
WITH b AS (SELECT n.n_regionkey AS rk, COUNT(*) AS cnt,
                  SUM(o.o_shippriority) AS sp, MAX(o.o_orderkey) AS mk
           FROM customer AS c
           JOIN nation AS n ON n.n_nationkey = c.c_nationkey
           JOIN orders AS o ON o.o_custkey = c.c_custkey
           GROUP BY n.n_regionkey)
SELECT b.rk, b.cnt, b.sp, b.mk FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-44: Phase 4, a LEFT index scan below a lookup in a CTE body ===
# The scan of orders by o_clerk moves below nation.  Customers 1..40 are
# the clerk of some orders; the 52 others of each region give a
# NULL-extended row.
let $explain_greps=
[LEFT JOIN] INDEX_SCAN orders AS o  <- n|
let $QUERY=
WITH b AS (SELECT n.n_regionkey AS rk, COUNT(*) AS cnt,
                  COUNT(o.o_orderkey) AS mo, SUM(o.o_orderkey) AS ks
           FROM customer AS c
           JOIN nation AS n ON n.n_nationkey = c.c_nationkey
           LEFT JOIN orders AS o ON o.o_clerk = c.c_custkey
           GROUP BY n.n_regionkey)
SELECT b.rk, b.cnt, b.mo, b.ks FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-45: Phase 4, an index scan below an index scan in a CTE body ===
# sa-24 in a body: sa_evt, keyed from customer, moves below the scan of
# orders, so each event of a customer counts once for each of the
# customer's orders above 1300 (customers 101..300 have one).
let $explain_greps=
[INNER] INDEX_SCAN orders AS o  <- c
[INNER] INDEX_SCAN sa_evt AS e  <- o|
let $QUERY=
WITH b AS (SELECT e.e_day AS d, COUNT(*) AS cnt, SUM(e.e_val) AS vs
           FROM customer AS c
           JOIN orders AS o ON o.o_custkey = c.c_custkey
           JOIN sa_evt AS e ON e.e_cust = c.c_custkey
           WHERE o.o_orderkey > 1300
           GROUP BY e.e_day)
SELECT b.d, b.cnt, b.vs FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-46: Phase 4, a lookup below a CTE lookup in a CTE body ===
# sa-27 in a body: nation, keyed from customer, moves below the lookup of
# oc, which goes one per row in a body.
let $explain_greps=
[INNER] CTE_LOOKUP CTE:oc AS oc  <- c
[INNER] PK_LOOKUP nation AS n  <- oc|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey),
     b AS (SELECT n.n_regionkey AS rk, COUNT(*) AS cnt, SUM(oc.late) AS sl
           FROM customer AS c
           JOIN oc ON oc.ck = c.c_custkey
           JOIN nation AS n ON n.n_nationkey = c.c_nationkey
           GROUP BY n.n_regionkey)
SELECT b.rk, b.cnt, b.sl FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-47: Phase 4, a CTE lookup below a lookup in a CTE body ===
# sa-29 in a body: the lookup of oc, keyed from customer, moves below
# nation.
let $explain_greps=
[INNER] CTE_LOOKUP CTE:oc AS oc  <- n|
let $QUERY=
WITH oc AS (SELECT o_custkey AS ck, COUNT(*) AS late, SUM(o_orderkey) AS ks
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey),
     b AS (SELECT n.n_regionkey AS rk, COUNT(*) AS cnt, SUM(oc.ks) AS sk
           FROM customer AS c
           JOIN nation AS n ON n.n_nationkey = c.c_nationkey
           JOIN oc ON oc.ck = c.c_custkey
           GROUP BY n.n_regionkey)
SELECT b.rk, b.cnt, b.sk FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-48: Phase 4, a LEFT lookup moved below a scan, in the middle of a CTE body ===
# supplier, keyed from customer, moves below the scan of orders, and
# nation, keyed from supplier, follows it: a LEFT lookup in the middle
# below a scan, whose NULL-extended rows (customers above 50) come from
# DBSPJ's sweep and reach nation (testCteNdbApiOuterJoin Test 27).
let $explain_greps=
[LEFT JOIN] PK_LOOKUP supplier AS s  <- o
[LEFT JOIN] PK_LOOKUP nation AS n  <- s|
let $QUERY=
WITH b AS (SELECT o.o_orderstatus AS st, COUNT(*) AS cnt,
                  COUNT(s.s_suppkey) AS ms, SUM(n.n_regionkey) AS sr
           FROM customer AS c
           JOIN orders AS o ON o.o_custkey = c.c_custkey
           LEFT JOIN supplier AS s ON s.s_suppkey = c.c_custkey
           LEFT JOIN nation AS n ON n.n_nationkey = s.s_nationkey
           GROUP BY o.o_orderstatus)
SELECT b.st, b.cnt, b.ms, b.sr FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-49: Phase 4, lookups chained below a CTE read by key in a CTE body ===
# The body's WHERE binds the key of the CTE a, so its root reads one group
# (lookupCte, decide_root_access), and customer, keyed from orders, moves
# below supplier.  Order 31 has the status F, the customer 31, so a
# supplier, and the clerk 32, whose nation 7 is in region 2.
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
Root access: lookupCte on the CTE key
[INNER] PK_LOOKUP supplier AS s  <- o2
[INNER] PK_LOOKUP customer AS c  <- s
[INNER] PK_LOOKUP nation AS nt  <- c|
let $QUERY=
WITH a AS (SELECT o_orderkey AS k, COUNT(*) AS n
           FROM orders GROUP BY o_orderkey),
     b AS (SELECT o2.o_orderstatus AS st, COUNT(*) AS cnt, SUM(a.n) AS an,
                  COUNT(c.c_custkey) AS mc, SUM(nt.n_regionkey) AS sr
           FROM a
           JOIN orders AS o2 ON o2.o_orderkey = a.k
           JOIN supplier AS s ON s.s_suppkey = o2.o_custkey
           JOIN customer AS c ON c.c_custkey = o2.o_clerk
           JOIN nation AS nt ON nt.n_nationkey = c.c_nationkey
           WHERE a.k = 31
           GROUP BY o2.o_orderstatus)
SELECT b.st, b.cnt, b.an, b.mc, b.sr FROM b;|
--source suite/ronsql/include/ronsql_check.inc

--echo
--echo === sa-50: Phase 4, a lookup below a CTE lookup in a CTE body that scans a CTE ===
# customer, keyed from orders, moves below the lookup of oc, which goes
# one per row below the scan of the CTE a.  oc has a group for each of
# the customers 101..300, the sum of its one order above 1300 (1200 plus
# the customer), so the INNER lookup of oc drops the 500 orders of the
# customers 1..100.
let $explain_greps=
[ROOT] CTE_SCAN CTE:a AS a
[INNER] CTE_LOOKUP CTE:oc AS oc  <- o2
[INNER] PK_LOOKUP customer AS c  <- oc
[INNER] PK_LOOKUP nation AS nt  <- c|
let $QUERY=
WITH a AS (SELECT o_orderkey AS k, COUNT(*) AS n
           FROM orders GROUP BY o_orderkey),
     oc AS (SELECT o_custkey AS ck, SUM(o_orderkey) AS ks
            FROM orders WHERE o_orderkey > 1300 GROUP BY o_custkey),
     b AS (SELECT nt.n_regionkey AS rk, COUNT(*) AS cnt, SUM(a.n) AS an,
                  SUM(oc.ks) AS sk
           FROM a
           JOIN orders AS o2 ON o2.o_orderkey = a.k
           JOIN oc ON oc.ck = o2.o_custkey
           JOIN customer AS c ON c.c_custkey = o2.o_custkey
           JOIN nation AS nt ON nt.n_nationkey = c.c_nationkey
           GROUP BY nt.n_regionkey)
SELECT b.rk, b.cnt, b.an, b.sk FROM b;|
--source suite/ronsql/include/ronsql_check.inc

DELIMITER ;|

--echo
--echo === sa-P1 (rejection): LEFT JOIN in the middle, dimension read after it ===
# sa_dim is LEFT-joined before part and orders.  A NULL-extended LEFT op
# does not run the ops below it, so part and orders cannot hang below it
# and stay siblings; the aggregation reads both.  Putting the LEFT JOIN
# last (sa-5) is the supported form.
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'SELECT p.p_brand, o.o_orderstatus, COUNT(*) AS cnt FROM lineitem AS l LEFT JOIN sa_dim AS d ON d.d_code = l.l_suppkey JOIN part AS p ON p.p_partkey = l.l_partkey JOIN orders AS o ON o.o_orderkey = l.l_orderkey GROUP BY p.p_brand, o.o_orderstatus;' 2>&1

--echo
--echo === sa-P6 (rejection): index scan after a LEFT lookup that the aggregation reads ===
# sa_dim is LEFT-joined before orders.  A NULL-extended LEFT op does not
# run the ops below it, so the scan of orders cannot hang below it and
# stays its sibling; the aggregation on orders reads sa_dim.
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'SELECT d.d_label, COUNT(*) AS cnt FROM customer AS c LEFT JOIN sa_dim AS d ON d.d_code = c.c_custkey JOIN orders AS o ON o.o_custkey = c.c_custkey GROUP BY d.d_label;' 2>&1

--echo
--echo === sa-P5 (rejection, G1): scan leaf, a LEFT index scan beside it ===
# Customers 1..40 are the clerk of 31 to 33 orders each: mysqld counts
# 7730 rows, RonSQL gave 1500.  sa_evt does not move below the LEFT scan
# of orders.
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'SELECT e.e_day, COUNT(*) AS cnt, SUM(e.e_val) AS vs FROM customer AS c LEFT JOIN orders AS o ON o.o_clerk = c.c_custkey JOIN sa_evt AS e ON e.e_cust = c.c_custkey GROUP BY e.e_day;' 2>&1

--disable_query_log
--disable_warnings
DROP TABLE sa_wide;
DROP TABLE sa_evt;
DROP TABLE sa_cut;
DROP TABLE sa_dim;
DROP TABLE sa_partsupp;
--enable_warnings
--enable_query_log
--source suite/ronsql_cte/include/cte_drop.inc
