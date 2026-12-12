# body_batch_size.inc — batch size family, data-driven CTE suite.
#
# Coverage for the batch of a scan whose rows stay in the data nodes
# (RONDB-1124, Dbspj::setLocalBatchSizes).  In an aggregating statement
# and in a CTE body no row goes to the NDB API, and DBSPJ chooses the
# batch of each scan of a table or of a CTE: 990 rows, or what the API
# sent if that is more, and at most 4096 divided by the tables the join
# scans; 131072 bytes for a table.  DUMP 2652 0 goes back to the batch
# the NDB API sent (384 rows with the default BatchSize, and 12 bytes a
# row for a joined table; at most 256 rows for a scan of a CTE).
#
# The statements are in batch_size_cases.inc and run twice: with the
# batch the NDB API sent, then with the batch DBSPJ chooses.  Each run of
# each statement is strict-diffed against the SAME bare-SQL MySQL
# baseline, so the rows do not depend on the batch.  Most statements have
# PARALLEL_SCANS = 1: one worker then scans every fragment, and with the
# rows of this suite (lineitem 3000, orders 1500) a table needs more
# than one batch.
#
#   bs-1   first table over a batch, a table read by key below it.
#   bs-2   joined table over a batch, a table read by key below it.
#   bs-3   the same, two fragments at once.
#   bs-4   three scanned tables.
#   bs-5   five scanned tables: 819 rows a table, and a joined scan over
#          a batch with a scan below it.
#   bs-6   CTE body of one table over a batch.
#   bs-7   CTE body with a joined scan.
#   bs-8   bs-2 with 16 fragment scans at once.
#   bs-10  scan of a CTE (1500 groups), a table read by key below it.
#   bs-11  CTE body that scans a CTE, a table read by key below it.
#   bs-12  bs-11 with 16 fragment scans at once.
#   bs-13  scan of a CTE, a LEFT lookup in the middle below it.
#   bs-14  bs-13 with a scan of the statement's second CTE.
#   bs-15  scan of a CTE, an INNER lookup that drops rows, a LEFT lookup
#          below it.
#   bs-16  to bs-18: bs-13 to bs-15 in a CTE body.
#   bs-19  bs-18 with INNER joins only.
#   bs-20  CTE body that scans a CTE, the INNER aggregation leaf below an
#          INNER lookup.
#   bs-21  CTE body that scans a CTE, an INNER lookup beside a LEFT
#          lookup written before it (bs-18's tree before the chain).
#   bs-22  scan of a CTE (1500 groups), an index scan below it.
#   bs-23  bs-22 in a CTE body.
#   bs-24  scan of a CTE (1500 groups), a LEFT index scan below it.
#   bs-25  bs-24 in a CTE body.
#   bs-9   bs-4 with the batch statistics printed (DUMP 2651): the lines
#          go to the node logs and are not compared, the case is that
#          printing them leaves the statement alone.  It runs once, after
#          the others.
#
# bs-10 to bs-25 are in batch_size_cte_scan_cases.inc, which
# body_batch_size_break.inc runs again with a real-time break after
# every group.
#
# What the batch is cannot be seen from the result of a statement.  The
# batch statistics show it: the "batch" figures of each line.

--source include/have_ndb.inc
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

--echo
--echo ##### The batch the NDB API sent #####

--exec $NDB_MGM -e "ALL DUMP 2652 0" > /dev/null
--sleep 0.5
--source suite/ronsql_cte/include/batch_size_cases.inc

--echo
--echo ##### The batch DBSPJ chooses #####

--exec $NDB_MGM -e "ALL DUMP 2652 1" > /dev/null
--sleep 0.5
--source suite/ronsql_cte/include/batch_size_cases.inc

--echo
--echo === bs-9: three scanned tables, the batch statistics printed ===

--exec $NDB_MGM -e "ALL DUMP 2651 1" > /dev/null
--sleep 0.5
DELIMITER |;
--let $RONSQL_PREFIX=PARALLEL_SCANS = 1
let $QUERY=
SELECT n.n_regionkey, COUNT(*), SUM(o.o_shippriority)
FROM nation AS n JOIN customer AS c ON c.c_nationkey = n.n_nationkey
JOIN orders AS o ON o.o_custkey = c.c_custkey
GROUP BY n.n_regionkey;|
--source suite/ronsql/include/ronsql_compare.inc
DELIMITER ;|
--exec $NDB_MGM -e "ALL DUMP 2651 0" > /dev/null

--source suite/ronsql_cte/include/cte_drop.inc
