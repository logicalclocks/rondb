# ==== Purpose ====
#
# Put data nodes 3 and 4 into a new node group. Tables created before this
# get new fragments, and move rows to them, at their next reorg.

--exec $NDB_MGM -e "create nodegroup 3,4" >> $NDB_TOOLS_OUTPUT
--sleep 5
--exec $NDB_WAITER --timeout=120 >> $NDB_TOOLS_OUTPUT
--echo # Created a node group with data nodes 3 and 4
