# ==== Purpose ====
#
# Check that the writes started by ndb_pod_test_begin.inc still succeed. Use
# it after each scenario. Prints nothing if they do.
#
# Each of the writers must have committed something. They then all write when
# the next scenario begins.
#
# ==== Usage ====
#
# --source suite/ndb/include/ndb_pod_test_check.inc

--disable_query_log
UPDATE test.pod_writers SET commits = 0;
--enable_query_log
--let $wait_timeout = 60
--let $wait_condition = SELECT MIN(commits) > 0 FROM test.pod_writers
--source include/wait_condition.inc
if (!$success)
{
  SELECT * FROM test.pod_writers;
  --die Not all writers have written to the cluster for 60 seconds
}
