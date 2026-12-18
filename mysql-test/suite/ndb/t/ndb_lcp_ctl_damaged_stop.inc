# Stops the data node and holds it before its start, so its files can change.
# The cluster has one data node, so this is a system restart: a restart of
# node 1 alone is refused with 5028 (node shutdown would cause system crash).
--exec $NDB_MGM -e "all restart -n" >> $NDB_TOOLS_OUTPUT
--exec $NDB_WAITER --not-started --wait-nodes=1 --timeout=300 >> $NDB_TOOLS_OUTPUT
# Read with the node down: a background checkpoint before the stop can move
# the usable copy to the other slot and remove the old one. After a
# checkpoint, sets $lcp_id, $usable and $free (the slot of the usable copy
# and the other one).
if (!$no_lcp)
{
  --exec $CTL lcpid_inc $FS $tid 0 > $MYSQLTEST_VARDIR/tmp/ndb_lcp_ctl.inc
  --source $MYSQLTEST_VARDIR/tmp/ndb_lcp_ctl.inc
  --remove_file $MYSQLTEST_VARDIR/tmp/ndb_lcp_ctl.inc
}
