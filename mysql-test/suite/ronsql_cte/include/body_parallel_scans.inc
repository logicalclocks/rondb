# body_parallel_scans.inc — PARALLEL_SCANS family, data-driven CTE suite.
#
# Coverage for the parallel scans of a pushed join (RONDB-1124): the RonSQL
# statement-head option
#   [EXPLAIN] [FRAGS_PER_WORKER = <k>] [PARALLEL_SCANS = <n>] [WITH ...] SELECT ...
# gives the statement n fragment scans that it may run at once, counted
# over all its workers (DBSPJ requests).  DBTC puts the fragments of the
# first table into no more workers than n, over several data nodes when n
# is below their number, and each worker scans n / workers fragments at
# once on every table it scans.  Without the option the data nodes take
# their own number, which THRMAN keeps from the CPU usage of the block
# threads (DUMP 104006).
#
# Every variant is strict-diffed against the SAME bare-SQL MySQL baseline
# (the prefix travels only on the RDRS RonSQL side via $RONSQL_PREFIX in
# ronsql_compare.inc), so result equality across the numbers follows
# transitively.  Shapes:
#
#   ps-1..4   nation -> customer -> orders, two scanned joined tables, the
#             first with a table below it; no option, n = 1, 2, 16.
#             n = 1 is one worker for the fragments of all data nodes.
#   ps-5      fs_batch shape (CTE_LOOKUP-probed aggregating CTE), n = 1 —
#             a worker over several data nodes with a CTE body, whose
#             first scan is shared by the fragments each worker holds.
#   ps-6      root-lookup CTE query (WHERE pk = const), n = 1 — the lookup
#             fires once, on the worker whose first fragment is 0, which
#             DBTC keeps first in a worker that spans data nodes.
#   ps-7      scanCte main root (FROM cte), n = 1 — the workers stay one
#             per fragment (cte_scan_start virtual-fragment mapping); must
#             still return correct results.
#   ps-8..9   first table read by key (WHERE pk = const) with a scanned
#             joined table; no option and n = 1.  One worker, which has
#             the whole number.
#   ps-10..11 FRAGS_PER_WORKER above the fragments of one data node, with
#             and without a number — all the fragments of the first table
#             in one worker.
#   ps-12..14 the data nodes' number at a forced level of CPU usage
#             (DUMP 104006 3, 0), then back to the measured usage.
#   ps-15     the workers: one with n = 1, more than one without the
#             option (DBSPJ counters; the same on every topology).
#   ps-16     EXPLAIN with the option — header line printed.
#   ps-17..18 PARALLEL_SCANS = 0 and 65536 — parse errors.
#
# Result correctness (what the compared shapes assert) is independent of
# the number by design.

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
--echo === ps-1: two scanned joined tables, the data nodes' number ===

let $QUERY=
SELECT n.n_regionkey, COUNT(*), SUM(o.o_shippriority)
FROM nation AS n JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-2: two scanned joined tables, PARALLEL_SCANS = 1 ===

# From here on every compared query has a prefix, which ronsql_compare.inc
# sends to RDRS only ($RONSQL_PREFIX): ronsql_cli would run the bare
# query, so ronsql_compare.inc requires its arm off.
--let $suppress_ronsql_cli=yes
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
SELECT n.n_regionkey, COUNT(*), SUM(o.o_shippriority)
FROM nation AS n JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-3: two scanned joined tables, PARALLEL_SCANS = 2 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 2
let $QUERY=
SELECT n.n_regionkey, COUNT(*), SUM(o.o_shippriority)
FROM nation AS n JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-4: two scanned joined tables, PARALLEL_SCANS = 16 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 16
let $QUERY=
SELECT n.n_regionkey, COUNT(*), SUM(o.o_shippriority)
FROM nation AS n JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-5: fs_batch shape, PARALLEL_SCANS = 1 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH cust_features AS (
  SELECT o_custkey AS k, COUNT(*) AS order_cnt, SUM(o_shippriority) AS prio_sum,
         MAX(o_orderdate) AS last_order
  FROM orders WHERE o_custkey >= 100 AND o_custkey < 200
  GROUP BY o_custkey)
SELECT c.c_custkey, COUNT(*), SUM(cust_features.order_cnt),
       SUM(cust_features.prio_sum), MAX(cust_features.last_order)
FROM customer AS c JOIN cust_features ON cust_features.k = c.c_custkey
WHERE c.c_custkey >= 100 AND c.c_custkey < 200
GROUP BY c.c_custkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-6: root-lookup CTE query (WHERE pk = const), PARALLEL_SCANS = 1 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH sums AS (
  SELECT o_custkey AS k, SUM(o_shippriority) AS t
  FROM orders GROUP BY o_custkey)
SELECT c.c_custkey, SUM(sums.t)
FROM customer AS c JOIN sums ON sums.k = c.c_custkey
WHERE c.c_custkey = 42
GROUP BY c.c_custkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-7: scanCte main root (workers stay per fragment), PARALLEL_SCANS = 1 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH sums AS (
  SELECT o_custkey AS k, SUM(o_shippriority) AS t
  FROM orders WHERE o_custkey >= 100 AND o_custkey < 200
  GROUP BY o_custkey)
SELECT MAX(sums.t), COUNT(*)
FROM sums;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-8: first table read by key, scanned joined table, the data nodes' number ===

--let $RONSQL_PREFIX=
--let $suppress_ronsql_cli=
let $QUERY=
SELECT c.c_custkey, COUNT(*), SUM(o.o_shippriority)
FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey
WHERE c.c_custkey = 42
GROUP BY c.c_custkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-9: first table read by key, scanned joined table, PARALLEL_SCANS = 1 ===

--let $suppress_ronsql_cli=yes
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
SELECT c.c_custkey, COUNT(*), SUM(o.o_shippriority)
FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey
WHERE c.c_custkey = 42
GROUP BY c.c_custkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-10: all fragments in one worker, FRAGS_PER_WORKER = 64 ===

--let $RONSQL_PREFIX=FRAGS_PER_WORKER = 64
let $QUERY=
SELECT n.n_regionkey, COUNT(*), SUM(o.o_shippriority)
FROM nation AS n JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-11: all fragments in one worker, two at once ===

--let $RONSQL_PREFIX=FRAGS_PER_WORKER = 64 PARALLEL_SCANS = 2
let $QUERY=
SELECT c.c_nationkey, COUNT(*), SUM(o.o_shippriority)
FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY c.c_nationkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-12: the data nodes' number at the highest level of CPU usage ===

# The rep thread's THRMAN keeps the number and sends it to DBTC every
# 100 ms; the DUMP forces its level, here the one of a busy node.
--exec $NDB_MGM -e "ALL DUMP 104006 3" > /dev/null
--sleep 0.5
--let $suppress_ronsql_cli=
let $QUERY=
SELECT n.n_regionkey, COUNT(*), SUM(o.o_shippriority)
FROM nation AS n JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-13: the data nodes' number at the lowest level of CPU usage ===

--exec $NDB_MGM -e "ALL DUMP 104006 0" > /dev/null
--sleep 0.5
let $QUERY=
SELECT n.n_regionkey, COUNT(*), SUM(o.o_shippriority)
FROM nation AS n JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === ps-14: back to the measured CPU usage ===

--exec $NDB_MGM -e "ALL DUMP 104006 255" > /dev/null
--sleep 0.5
let $QUERY=
SELECT c.c_nationkey, COUNT(*), SUM(o.o_shippriority)
FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY c.c_nationkey;|
--source suite/ronsql/include/ronsql_compare.inc

DELIMITER ;|

--echo
--echo === ps-15: one worker with PARALLEL_SCANS = 1, more without the option ===

# The scans DBSPJ receives count its requests: one per worker.  Only the
# RonSQL statement runs between the two readings (mysqld's own pushed join
# would be counted too), and the level is forced low so that the number
# does not depend on what the test machine is doing.
--exec $NDB_MGM -e "ALL DUMP 104006 0" > /dev/null
--sleep 0.5
SET @spj0 = (SELECT SUM(val) FROM ndbinfo.counters
             WHERE block_name = 'DBSPJ' AND
                   counter_name IN ('RANGE_SCANS_RECEIVED', 'TABLE_SCANS_RECEIVED'));
--exec printf '{"query":"PARALLEL_SCANS = 1 SELECT c.c_nationkey, COUNT(*), SUM(o.o_shippriority) FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey GROUP BY c.c_nationkey;","database":"test","outputFormat":"TEXT"}' > $MYSQL_TMP_DIR/ps-count-body
--exec curl -s -X POST -H "Content-Type: application/json" http://$RDRS_NOKEY_HOST:$RDRS_NOKEY_PORT/0.1.0/ronsql --data-binary @$MYSQL_TMP_DIR/ps-count-body > /dev/null
SELECT CAST((SELECT SUM(val) FROM ndbinfo.counters
             WHERE block_name = 'DBSPJ' AND
                   counter_name IN ('RANGE_SCANS_RECEIVED', 'TABLE_SCANS_RECEIVED'))
            - @spj0 AS SIGNED) AS workers_with_parallel_scans_1;

SET @spj0 = (SELECT SUM(val) FROM ndbinfo.counters
             WHERE block_name = 'DBSPJ' AND
                   counter_name IN ('RANGE_SCANS_RECEIVED', 'TABLE_SCANS_RECEIVED'));
--exec printf '{"query":"SELECT c.c_nationkey, COUNT(*), SUM(o.o_shippriority) FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey GROUP BY c.c_nationkey;","database":"test","outputFormat":"TEXT"}' > $MYSQL_TMP_DIR/ps-count-body
--exec curl -s -X POST -H "Content-Type: application/json" http://$RDRS_NOKEY_HOST:$RDRS_NOKEY_PORT/0.1.0/ronsql --data-binary @$MYSQL_TMP_DIR/ps-count-body > /dev/null
SELECT CAST((SELECT SUM(val) FROM ndbinfo.counters
             WHERE block_name = 'DBSPJ' AND
                   counter_name IN ('RANGE_SCANS_RECEIVED', 'TABLE_SCANS_RECEIVED'))
            - @spj0 AS SIGNED) > 1 AS more_than_one_worker_without_the_option;
--remove_file $MYSQL_TMP_DIR/ps-count-body
--exec $NDB_MGM -e "ALL DUMP 104006 255" > /dev/null

--echo
--echo === ps-16: EXPLAIN prints the requested value ===
--let $EXPLAIN_FILE=$MYSQL_TMP_DIR/expl_ps_16.out
--let $QUERY=PARALLEL_SCANS = 2 SELECT c.c_nationkey, COUNT(*) FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey GROUP BY c.c_nationkey;
--source suite/ronsql/include/ronsql_explain.inc
--exec grep -oF 'PARALLEL_SCANS = 2 (the fragment scans' $EXPLAIN_FILE
--remove_file $EXPLAIN_FILE

--echo
--echo === ps-17: PARALLEL_SCANS = 0 is a parse error ===
--exec printf '{"query":"PARALLEL_SCANS = 0 SELECT COUNT(*) FROM orders;","database":"test","outputFormat":"TEXT"}' > $MYSQL_TMP_DIR/ps-err-body
--exec curl -s -X POST -H "Content-Type: application/json" http://$RDRS_NOKEY_HOST:$RDRS_NOKEY_PORT/0.1.0/ronsql --data-binary @$MYSQL_TMP_DIR/ps-err-body | grep -oF 'PARALLEL_SCANS must be an integer from 1 to 65535'

--echo
--echo === ps-18: PARALLEL_SCANS = 65536 is a parse error ===
--exec printf '{"query":"PARALLEL_SCANS = 65536 SELECT COUNT(*) FROM orders;","database":"test","outputFormat":"TEXT"}' > $MYSQL_TMP_DIR/ps-err-body
--exec curl -s -X POST -H "Content-Type: application/json" http://$RDRS_NOKEY_HOST:$RDRS_NOKEY_PORT/0.1.0/ronsql --data-binary @$MYSQL_TMP_DIR/ps-err-body | grep -oF 'PARALLEL_SCANS must be an integer from 1 to 65535'
--remove_file $MYSQL_TMP_DIR/ps-err-body

--source suite/ronsql_cte/include/cte_drop.inc
