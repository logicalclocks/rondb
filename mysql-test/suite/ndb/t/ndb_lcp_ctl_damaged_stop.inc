# Stops the data node and holds it before its start, so its files can change.
--exec $NDB_MGM -e "1 restart -n" >> $NDB_TOOLS_OUTPUT
--exec $NDB_WAITER --not-started --wait-nodes=1 --timeout=300 >> $NDB_TOOLS_OUTPUT
