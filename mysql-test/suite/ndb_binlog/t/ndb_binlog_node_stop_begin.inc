# ==== Purpose ====
#
# First part of each case in ndb_binlog_node_stop_failure_3rpl. Starts to
# write rows to test.t1 on the connection writer, and returns when the writes
# are under way. They go on until ndb_binlog_node_stop_end.inc.
#
# The test is then to restart node 1 with -n in the background, and have the
# exit code of ndb_mgm written to the file $_NODE_STOP_RC.

--let _NODE_STOP_RC= $MYSQLTEST_VARDIR/tmp/ndb_binlog_node_stop.rc

--disable_query_log
connection server1;
UPDATE test.control SET stop = 0;
--let $_rows= `SELECT COUNT(*) FROM test.t1`

connection writer;
--send CALL test.write_rows()

connection server1;
--let $wait_timeout= 60
--let $wait_condition= SELECT COUNT(*) > $_rows + 100 FROM test.t1
--source include/wait_condition.inc
--enable_query_log
