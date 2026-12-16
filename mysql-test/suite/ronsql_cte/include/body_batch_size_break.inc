# body_batch_size_break.inc — the real-time break of a CTE scan that sends
# rows (RONDB-1124, Dblqh::cteScanEmitResults) under DBLQH error insert
# 5165, data-driven CTE suite.
#
# A scan of a CTE sends its groups as rows, to DBSPJ as the parent rows of
# the next table or to the NDB API.  DBLQH estimates the time it has
# executed and goes on from a CONTINUEB when the estimate reaches 10
# microseconds, about every 23 rows.  With 5165 set it takes the break
# after every group, so every row of a batch comes from a CONTINUEB of its
# own, and a break falls on every boundary: the first and the last group
# of a batch, a batch that ends at its row limit, and the last group of
# the scan.
#
#   bsb-1..16 the statements of batch_size_cte_scan_cases.inc (bs-10 to
#             bs-25): the rows go to DBSPJ, 990 a batch.  A request
#             reads the parts of the CTE one at a time, a batch or more
#             each, so bs-13 to bs-18, bs-21, bs-24 and bs-25 sweep a LEFT lookup's
#             misses after each of those batches.
#   bsb-4     rows to the NDB API over several batches (700 groups, 256 a
#             batch).
#   bsb-5     rows to the NDB API with a filter that rejects most groups:
#             a rejected group counts toward the break too.
#
# Every statement is strict-diffed against the bare-SQL MySQL baseline.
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

# Every compared statement has a prefix, which ronsql_compare.inc sends to
# RDRS only ($RONSQL_PREFIX): ronsql_cli would run the bare statement, so
# ronsql_compare.inc requires its arm off.
--let $suppress_ronsql_cli=yes

--exec $NDB_MGM -e "ALL ERROR 5165" > /dev/null

--echo
--echo ##### bsb-1..16: the rows go to DBSPJ #####

--source suite/ronsql_cte/include/batch_size_cte_scan_cases.inc

DELIMITER |;

--echo
--echo === bsb-4: rows from a CTE to the API over several batches ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH s AS (
  SELECT o_orderkey AS k, COUNT(*) AS c, SUM(o_custkey) AS t
  FROM orders
  WHERE o_orderkey <= 700
  GROUP BY o_orderkey)
SELECT k, c, t
FROM s;|
--source suite/ronsql/include/ronsql_compare.inc

--echo
--echo === bsb-5: rows from a CTE to the API, most groups rejected ===

--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
WITH s AS (
  SELECT o_orderkey AS k, COUNT(*) AS c, SUM(o_custkey) AS t
  FROM orders
  GROUP BY o_orderkey)
SELECT k, c, t
FROM s
WHERE k < 40;|
--source suite/ronsql/include/ronsql_compare.inc

DELIMITER ;|

--exec $NDB_MGM -e "ALL ERROR 0" > /dev/null

--source suite/ronsql_cte/include/cte_drop.inc
