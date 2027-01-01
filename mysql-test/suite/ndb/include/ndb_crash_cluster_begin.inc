# ==== Purpose ====
#
# Prepare all data nodes to stop at an error insert in DBDICT. The test then
# runs the schema change that hits it, and sources ndb_crash_cluster_end.inc.
#
# ==== Usage ====
#
# --let $ndb_crash_error = ERROR_INSERT
# --source suite/ndb/include/ndb_crash_cluster_begin.inc
# ... schema change, its error must be accepted ...
# --source suite/ndb/include/ndb_crash_cluster_end.inc
#
# DUMP 2602 1 makes a data node that stops at an error insert start again
# without joining the cluster, so that the test can wait for the crash.

--exec $NDB_MGM -e "all dump 2602 1" >> $NDB_TOOLS_OUTPUT
--exec $NDB_MGM -e "all error $ndb_crash_error" >> $NDB_TOOLS_OUTPUT
