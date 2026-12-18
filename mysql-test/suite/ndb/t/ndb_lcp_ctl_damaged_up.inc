# Waits for the data node to be started and the MySQL Server to write again,
# then counts the rows of $t against $rows.
--exec $NDB_WAITER --wait-nodes=1 --timeout=300 >> $NDB_TOOLS_OUTPUT
--source include/ndb_not_readonly.inc
--eval SELECT COUNT(*) = $rows AS all_rows FROM $t
