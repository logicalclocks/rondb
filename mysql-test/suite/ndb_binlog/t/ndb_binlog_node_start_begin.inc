# ==== Purpose ====
#
# First part of each case in ndb_binlog_node_start_failure. Stops node 2, starts
# to write rows to test.t1 on the connection writer and tells node 2 to start.
# The writes go on until ndb_binlog_node_start_end.inc.
#
# ==== Usage ====
#
# [--let $before_start= COMMAND]
# --source suite/ndb_binlog/t/ndb_binlog_node_start_begin.inc
#
# The management client runs $before_start when node 2 is stopped and the rows
# are being written, just before node 2 starts.

--exec $NDB_MGM -e "2 restart -n" >> $NDB_TOOLS_OUTPUT
--exec $NDB_WAITER --wait-nodes=2 --not-started --timeout=60 >> $NDB_TOOLS_OUTPUT

--disable_query_log
connection server2;
UPDATE test.control SET stop = 0;
--let $_rows= `SELECT COUNT(*) FROM test.t1`

connection writer;
--send CALL test.write_rows()

connection server2;
--let $wait_timeout= 60
--let $wait_condition= SELECT COUNT(*) > $_rows + 100 FROM test.t1
--source include/wait_condition.inc
--enable_query_log

if ($before_start)
{
  --exec $NDB_MGM -e "$before_start" >> $NDB_TOOLS_OUTPUT
  --let $before_start=
}
--exec $NDB_MGM -e "2 start" >> $NDB_TOOLS_OUTPUT
