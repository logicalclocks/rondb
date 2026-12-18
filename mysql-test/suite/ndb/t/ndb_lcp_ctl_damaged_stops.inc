# Starts the data node over damaged control files of $t that leave no usable
# copy under a DIH checkpoint. The start must stop, and stop again at the
# next start: the node logs one "Damaged LCP control file" line per damaged
# file read, so $want lines are two starts. The files must still be there.
# Then the saved files go back, and the next start comes up with every row.
--exec $NDB_MGM -e "1 start" >> $NDB_TOOLS_OUTPUT
--exec $CTL waitlog $NDBD_LOG "Damaged LCP control file, tab.$tid,0." $want
--exec $CTL state $FS $tid 0
--exec $CTL restore $FS $tid 0
--source ndb_lcp_ctl_damaged_up.inc
