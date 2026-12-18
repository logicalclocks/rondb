# Stops the data node and holds it before its start, so its files can change.
# The cluster has one data node, so this is a system restart: a restart of
# node 1 alone is refused with 5028 (node shutdown would cause system crash).
--exec $NDB_MGM -e "all restart -n" >> $NDB_TOOLS_OUTPUT
--exec $NDB_WAITER --not-started --wait-nodes=1 --timeout=300 >> $NDB_TOOLS_OUTPUT
