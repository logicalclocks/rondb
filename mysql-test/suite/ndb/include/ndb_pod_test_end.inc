# ==== Purpose ====
#
# Last part of the tests that stop and start data nodes with ndb_pods.pl.
# Ends the writes started by ndb_pod_test_begin.inc, and checks that no
# confirmed write is lost and that the replicas agree.
#
# ==== Usage ====
#
# [--let $ndb_expected_replicas = 1]    # NoOfReplicas, default 2
# --source suite/ndb/include/ndb_pod_test_end.inc

--disable_query_log
UPDATE test.pod_control SET stop = 1;
# The clients have disconnected. $wait_condition is evaluated on this connection.
--let $wait_timeout = 60
--let $wait_condition = SELECT COUNT(*) = 0 FROM information_schema.processlist WHERE db = 'test' AND id <> CONNECTION_ID()
--source include/wait_condition.inc
if (!$success)
{
  --die The clients that write to the cluster have not ended after 60 seconds
}
--enable_query_log

--echo # Confirmed writes that are lost
# When all data nodes have been down, the index statistics thread of the MySQL
# Server may not be ready yet. There is a warning 1013 with error 4721 then.
--disable_warnings
SELECT COUNT(*) AS lost FROM pod_committed c LEFT JOIN t1 ON t1.id = c.id WHERE t1.id IS NULL OR t1.v < c.v;
--enable_warnings

--let $ndb_db = test
--let $ndb_table = t1
--source include/ndb_assert_frag_replica_consistency.inc

--disable_query_log
DROP PROCEDURE test.pod_writes;
DROP PROCEDURE test.pod_long_transactions;
DROP TABLE test.t1, test.pod_committed, test.pod_control, test.pod_writers;
--remove_files_wildcard $MYSQLTEST_VARDIR/tmp pod_writer_*
--enable_query_log

# The data nodes have been restarted in all sorts of ways, the next test gets
# a cluster started from scratch
--source include/force_restart.inc
