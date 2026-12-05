# body_cte_scan_parts.inc — the parts of a CTE that each worker reads,
# data-driven CTE suite (RONDB-1124, parallel scans step 6a).
#
# A finished CTE is held as one part on each data node.  A statement that
# scans a CTE (FROM cte in the main query or in a later CTE body) must read
# every part exactly once over all its workers (DBSPJ requests): part K is
# read by the worker that holds fragment (K modulo R) of the statement's
# routing table, R being its fragment count (Dbspj::cte_scan_start).  The
# routing table is the first table of the main query, or of the first CTE
# body when the main query starts with a CTE.
#
# The cases vary how the parts fall on the workers:
#
#   csp-1..3  routing table with 2 fragments.  On the topologies with more
#             than two data nodes there are fewer workers than parts, so a
#             worker reads several.  Before step 6a every worker then read
#             every part, and the groups came once per worker.
#             csp-1 rows from the CTE, csp-2 an aggregate over it, csp-3 a
#             CTE that reads a CTE, with the 2-fragment table as the first
#             table of the main query.
#   csp-4..5  routing table with 1 fragment: one worker reads all parts.
#   csp-6..9  PARALLEL_SCANS = 1 on tables with the default fragments: one
#             worker for all fragments, which reads the parts one at a
#             time.  csp-6 rows, csp-7 rows over several batches (1500
#             groups, 256 a batch), csp-8 an aggregate, csp-9 a CTE that
#             reads a CTE.
#   csp-10    two CTEs without a dependency, PARALLEL_SCANS = 1.
#   csp-11..12 two CTEs without a dependency whose bodies each scan a
#             joined table, PARALLEL_SCANS = 8 and 2.  A worker runs both
#             bodies at the same time and divides its share of the number
#             between them (Dbspj::cteBodyParallelScansShare); with 2 the
#             share is 1 and each body still scans one fragment at a time.
#   csp-13    the workers of a statement that scans a CTE: one with
#             PARALLEL_SCANS = 1, two with 2 (DBSPJ counters; the same on
#             every topology).
#
# Every case is strict-diffed against the bare-SQL MySQL baseline; the
# prefix travels only on the RDRS RonSQL side ($RONSQL_PREFIX in
# ronsql_compare.inc).

--source include/have_ndb.inc
--disable_warnings
call mtr.add_suppression("Schema dist coordinator detected timeout");
call mtr.add_suppression("Participant timeout");
--enable_warnings
--let $strict_diff=yes
--source suite/ronsql_cte/include/cte_schema.inc
--source suite/ronsql_cte/include/cte_data.inc

# 1500 rows, 300 values of g (5 rows each), v in 0..6.
--disable_query_log
--disable_warnings
CREATE TABLE csp2 (
  id INT NOT NULL,
  g  INT NOT NULL,
  v  INT NOT NULL,
  PRIMARY KEY USING HASH (id)
) ENGINE=NDB PARTITION BY KEY (id) PARTITIONS 2;
CREATE TABLE csp1 (
  id INT NOT NULL,
  g  INT NOT NULL,
  v  INT NOT NULL,
  PRIMARY KEY USING HASH (id)
) ENGINE=NDB PARTITION BY KEY (id) PARTITIONS 1;
INSERT INTO csp2 SELECT o_orderkey, o_custkey, MOD(o_orderkey, 7) FROM orders;
INSERT INTO csp1 SELECT o_orderkey, o_custkey, MOD(o_orderkey, 7) FROM orders;
--enable_warnings
--enable_query_log

DELIMITER |;

--echo
--echo === csp-1: rows from a CTE, routing table with 2 fragments ===
let $QUERY=
WITH s AS (
  SELECT g AS k, COUNT(*) AS c, SUM(v) AS t
  FROM csp2 GROUP BY g)
SELECT k, c, t
FROM s;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-2: aggregate over a CTE, routing table with 2 fragments ===
let $QUERY=
WITH s AS (
  SELECT g AS k, COUNT(*) AS c, SUM(v) AS t
  FROM csp2 GROUP BY g)
SELECT COUNT(*), SUM(s.c), SUM(s.t), MAX(s.t)
FROM s;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-3: a CTE that reads a CTE, routing table with 2 fragments ===
let $QUERY=
WITH a AS (
  SELECT g AS k, COUNT(*) AS n
  FROM csp2 GROUP BY g),
     c AS (
  SELECT k, SUM(n) AS n2
  FROM a GROUP BY k)
SELECT COUNT(*) AS cnt, SUM(c.n2) AS sn
FROM csp2 AS x
JOIN c ON c.k = x.g;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-4: rows from a CTE, routing table with 1 fragment ===
let $QUERY=
WITH s AS (
  SELECT g AS k, COUNT(*) AS c, SUM(v) AS t
  FROM csp1 GROUP BY g)
SELECT k, c, t
FROM s;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-5: aggregate over a CTE, routing table with 1 fragment ===
let $QUERY=
WITH s AS (
  SELECT g AS k, COUNT(*) AS c, SUM(v) AS t
  FROM csp1 GROUP BY g)
SELECT COUNT(*), SUM(s.c), SUM(s.t), MAX(s.t)
FROM s;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-6: rows from a CTE, PARALLEL_SCANS = 1 ===

# From here on every compared query has a prefix, which ronsql_compare.inc
# sends to RDRS only ($RONSQL_PREFIX): ronsql_cli would run the bare
# query, so ronsql_compare.inc requires its arm off.
--let $suppress_ronsql_cli=yes
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH s AS (
  SELECT o_custkey AS k, COUNT(*) AS c, SUM(o_shippriority) AS t
  FROM orders GROUP BY o_custkey)
SELECT k, c, t
FROM s;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-7: rows from a CTE over several batches, PARALLEL_SCANS = 1 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH s AS (
  SELECT o_orderkey AS k, COUNT(*) AS c, SUM(o_custkey) AS t
  FROM orders GROUP BY o_orderkey)
SELECT k, c, t
FROM s;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-8: aggregate over a CTE, PARALLEL_SCANS = 1 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH s AS (
  SELECT o_custkey AS k, COUNT(*) AS c, SUM(o_shippriority) AS t
  FROM orders GROUP BY o_custkey)
SELECT COUNT(*), SUM(s.c), SUM(s.t), MAX(s.c)
FROM s;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-9: a CTE that reads a CTE, PARALLEL_SCANS = 1 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(*) AS n
  FROM orders GROUP BY o_custkey),
     c AS (
  SELECT k, SUM(n) AS n2
  FROM a GROUP BY k)
SELECT COUNT(*) AS cnt, SUM(c.n2) AS sn
FROM customer AS cu
JOIN c ON c.k = cu.c_custkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-10: two CTEs without a dependency, PARALLEL_SCANS = 1 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH a AS (
  SELECT o_custkey AS k, COUNT(*) AS n
  FROM orders GROUP BY o_custkey),
     b AS (
  SELECT o_custkey AS bk, SUM(o_shippriority) AS spr
  FROM orders GROUP BY o_custkey)
SELECT COUNT(*) AS cnt, SUM(a.n) AS sn, SUM(b.spr) AS sp
FROM customer AS cu
JOIN a ON a.k = cu.c_custkey
JOIN b ON b.bk = cu.c_custkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-11: two CTEs with joined scans at the same time, PARALLEL_SCANS = 8 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 8
let $QUERY=
WITH a AS (
  SELECT c.c_nationkey AS k, COUNT(*) AS n
  FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey
  GROUP BY c.c_nationkey),
     b AS (
  SELECT c.c_nationkey AS bk, SUM(o.o_shippriority) AS spr
  FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey
  GROUP BY c.c_nationkey)
SELECT COUNT(*) AS cnt, SUM(a.n) AS sn, SUM(b.spr) AS sp
FROM nation AS na
JOIN a ON a.k = na.n_nationkey
JOIN b ON b.bk = na.n_nationkey;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === csp-12: two CTEs with joined scans at the same time, PARALLEL_SCANS = 2 ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 2
let $QUERY=
WITH a AS (
  SELECT c.c_nationkey AS k, COUNT(*) AS n
  FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey
  GROUP BY c.c_nationkey),
     b AS (
  SELECT c.c_nationkey AS bk, SUM(o.o_shippriority) AS spr
  FROM customer AS c JOIN orders AS o ON o.o_custkey = c.c_custkey
  GROUP BY c.c_nationkey)
SELECT COUNT(*) AS cnt, SUM(a.n) AS sn, SUM(b.spr) AS sp
FROM nation AS na
JOIN a ON a.k = na.n_nationkey
JOIN b ON b.bk = na.n_nationkey;|
--source suite/ronsql/include/ronsql_compare.inc

DELIMITER ;|

--echo
--echo === csp-13: one worker with PARALLEL_SCANS = 1, two with 2 ===

# The scans DBSPJ receives count its requests: one per worker.  Only the
# RonSQL statement runs between the two readings.  The routing table is
# orders, which has two fragments or more on every topology.
SET @spj0 = (SELECT SUM(val) FROM ndbinfo.counters
             WHERE block_name = 'DBSPJ' AND
                   counter_name IN ('RANGE_SCANS_RECEIVED', 'TABLE_SCANS_RECEIVED'));
--exec printf '{"query":"PARALLEL_SCANS = 1 WITH s AS (SELECT o_custkey AS k, COUNT(*) AS c FROM orders GROUP BY o_custkey) SELECT COUNT(*), SUM(s.c) FROM s;","database":"test","outputFormat":"TEXT"}' > $MYSQL_TMP_DIR/csp-count-body
--exec curl -s -X POST -H "Content-Type: application/json" http://$RDRS_NOKEY_HOST:$RDRS_NOKEY_PORT/0.1.0/ronsql --data-binary @$MYSQL_TMP_DIR/csp-count-body > /dev/null
SELECT CAST((SELECT SUM(val) FROM ndbinfo.counters
             WHERE block_name = 'DBSPJ' AND
                   counter_name IN ('RANGE_SCANS_RECEIVED', 'TABLE_SCANS_RECEIVED'))
            - @spj0 AS SIGNED) AS workers_of_a_cte_scan_with_parallel_scans_1;

SET @spj0 = (SELECT SUM(val) FROM ndbinfo.counters
             WHERE block_name = 'DBSPJ' AND
                   counter_name IN ('RANGE_SCANS_RECEIVED', 'TABLE_SCANS_RECEIVED'));
--exec printf '{"query":"PARALLEL_SCANS = 2 WITH s AS (SELECT o_custkey AS k, COUNT(*) AS c FROM orders GROUP BY o_custkey) SELECT COUNT(*), SUM(s.c) FROM s;","database":"test","outputFormat":"TEXT"}' > $MYSQL_TMP_DIR/csp-count-body
--exec curl -s -X POST -H "Content-Type: application/json" http://$RDRS_NOKEY_HOST:$RDRS_NOKEY_PORT/0.1.0/ronsql --data-binary @$MYSQL_TMP_DIR/csp-count-body > /dev/null
SELECT CAST((SELECT SUM(val) FROM ndbinfo.counters
             WHERE block_name = 'DBSPJ' AND
                   counter_name IN ('RANGE_SCANS_RECEIVED', 'TABLE_SCANS_RECEIVED'))
            - @spj0 AS SIGNED) AS workers_of_a_cte_scan_with_parallel_scans_2;
--remove_file $MYSQL_TMP_DIR/csp-count-body

--disable_query_log
DROP TABLE csp2;
DROP TABLE csp1;
--enable_query_log
--source suite/ronsql_cte/include/cte_drop.inc
