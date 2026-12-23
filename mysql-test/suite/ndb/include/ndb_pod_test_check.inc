# ==== Purpose ====
#
# Check that the writes started by ndb_pod_test_begin.inc still succeed. Use
# it after each scenario. Prints nothing if they do.
#
# ==== Usage ====
#
# --source suite/ndb/include/ndb_pod_test_check.inc

--let $_pod_last_id = `SELECT IFNULL(MAX(id), 0) FROM test.pod_committed`
--let $wait_timeout = 60
--let $wait_condition = SELECT IFNULL(MAX(id), 0) > $_pod_last_id FROM test.pod_committed
--source include/wait_condition.inc
if (!$success)
{
  --die No write to the cluster has succeeded for 60 seconds
}
