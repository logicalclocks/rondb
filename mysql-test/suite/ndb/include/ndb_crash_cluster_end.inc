# ==== Purpose ====
#
# Wait until all data nodes have stopped at the error insert of
# ndb_crash_cluster_begin.inc, and start the cluster again.

--exec $NDB_WAITER --not-started --timeout=120 >> $NDB_TOOLS_OUTPUT
--exec $NDB_MGM -e "all start" >> $NDB_TOOLS_OUTPUT
--exec $NDB_WAITER --timeout=600 >> $NDB_TOOLS_OUTPUT
--echo # All data nodes have crashed and are started again
