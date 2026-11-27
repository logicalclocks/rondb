# body_star_agg.inc — star and snowflake joins with pushed aggregation
# (pushdown_join_aggregation/star_schema_chain_plan.md Phase 1a),
# data-driven suite.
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
# Local tables:
#   sa_partsupp: (ps_partkey, ps_suppkey) hash PK, the pairs of part x
#                supplier with MOD(partkey + suppkey, 4) <> 0, so the
#                INNER join removes a quarter of the lineitems
#   sa_dim:      d_code 1..40 (hash PK) with a unique hash index on d_alt
#                (= d_code); suppliers 41..50 have no row, so a LEFT JOIN
#                NULL-extends them and an INNER join removes them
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
#   P1 rejection: a LEFT JOIN in the middle stops the chain, and the
#      aggregation reads a dimension after it (put LEFT JOINs last)
#   P2 rejection: a lookup after an INDEX_SCAN child stays off the chain
#      until Phase 2 (scans in the chain)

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
--echo === sa-P2 (rejection): lookup after an INDEX_SCAN child, until Phase 2 ===
# orders is an INDEX_SCAN child of customer (idx_o_custkey).  Phase 1a
# moves lookups only below lookups, so nation stays a sibling of orders
# and the aggregation cannot read orders from the leaf nation.
--error 1
--exec $RONSQL_CLI_EXE --connect-string $NDB_CONNECTSTRING -D test -e 'SELECT n.n_name, SUM(o.o_shippriority) AS prio FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey JOIN nation AS n ON n.n_nationkey = c.c_nationkey GROUP BY n.n_name;' 2>&1

--disable_query_log
--disable_warnings
DROP TABLE sa_dim;
DROP TABLE sa_partsupp;
--enable_warnings
--enable_query_log
--source suite/ronsql_cte/include/cte_drop.inc
