# Starts the data node over damaged control files of $t that leave no usable
# copy under a DIH checkpoint. The start must stop, and stop again at the
# next start: two "node start aborted" lines, and $want "Damaged LCP control
# file" lines (one per damaged file read), counted only past the mark, since
# every table here can have the same id. The files must still be there.
# Then the saved files go back before the angel's third start (the .cnf's
# StartFailRetryDelay), and that start comes up with every row.
--let $MARK= $MYSQLTEST_VARDIR/tmp/ndb_lcp_ctl.mark
--exec $CTL mark $NDBD_LOG $MARK
--exec $NDB_MGM -e "1 start" >> $NDB_TOOLS_OUTPUT
--exec $CTL waitlog $NDBD_LOG "node start aborted" 2 $MARK
--exec $CTL waitlog $NDBD_LOG "Damaged LCP control file, tab.$tid,0." $want $MARK
--remove_file $MARK
--exec $CTL state $FS $tv 0
--exec $CTL restore $FS $tv 0
--source ndb_lcp_ctl_damaged_up.inc
