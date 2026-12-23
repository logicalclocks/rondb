# ==== Purpose ====
#
# Last part of the tests that stop and start data nodes with ndb_pods.pl.
# Ends the writes started by ndb_pod_test_begin.inc, and checks that no
# confirmed write is lost and that the replicas agree.
#
# ==== Usage ====
#
# --source suite/ndb/include/ndb_pod_test_end.inc

--disable_query_log
UPDATE test.pod_control SET stop = 1;
--connection pod_writes
--disable_result_log
--disable_warnings
--reap
--enable_warnings
--enable_result_log
--disconnect pod_writes
--connection default
--enable_query_log

--echo # Confirmed writes that are lost
SELECT COUNT(*) AS lost FROM pod_committed c LEFT JOIN t1 ON t1.id = c.id WHERE t1.id IS NULL OR t1.v < c.v;

--let $ndb_db = test
--let $ndb_table = t1
--source include/ndb_assert_frag_replica_consistency.inc

--disable_query_log
DROP PROCEDURE test.pod_writes;
DROP TABLE test.t1, test.pod_committed, test.pod_control;
--enable_query_log

# The data nodes have been restarted in all sorts of ways, the next test gets
# a cluster started from scratch
--source include/force_restart.inc
