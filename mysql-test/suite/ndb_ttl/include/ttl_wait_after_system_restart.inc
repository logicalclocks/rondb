# suite/ndb_ttl/include/ttl_wait_after_system_restart.inc
#
# After all data nodes were stopped and started: wait until this mysqld is
# connected to the cluster again, schema distribution is ready and the given
# table can be read. Nothing is written to the result file.
#
# USAGE
#
#   --let $ttl_restart_table = test.t1
#   --source suite/ndb_ttl/include/ttl_wait_after_system_restart.inc

--source include/ndb_wait_connected.inc
# NDB DDL is refused ("Schema distribution is not ready") until the binlog
# thread has its ndb_schema event subscriptions again
--source include/ndb_not_readonly.inc

--disable_query_log
--disable_result_log
let $mysql_errno= 1;
let $ttl_restart_counter= 600;
while ($mysql_errno)
{
  --error 0,1296,4009
  eval SELECT id FROM $ttl_restart_table WHERE id = 0;
  if ($mysql_errno)
  {
    if (!$ttl_restart_counter)
    {
      die Timed out waiting for the table to become readable after the restart;
    }
    dec $ttl_restart_counter;
    --sleep 0.1
  }
}
--enable_result_log
--enable_query_log
