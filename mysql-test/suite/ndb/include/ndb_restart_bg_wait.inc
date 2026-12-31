# ==== Purpose ====
#
# Wait until a data node that the test restarts with -n in the background is
# not started. The test starts that restart as
#
#   --exec_in_background sh -c "$NDB_MGM -e '<node> restart -n' > OUT 2>&1; echo \$? > RC" > /dev/null 2>&1
#
# The test fails if the restart command fails. That happens if the node crashes
# instead of stopping.
#
# ==== Usage ====
#
# --let $ndb_restart_bg_node = NODE_ID
# --let $ndb_restart_bg_rc = RC
# --source suite/ndb/include/ndb_restart_bg_wait.inc
#
# RC gets the exit code of the restart command. It is removed here.

--let _NRBW_NODE = $ndb_restart_bg_node
--let _NRBW_RC = $ndb_restart_bg_rc

--perl
  use strict;
  my $node = $ENV{'_NRBW_NODE'} or die "ndb_restart_bg_node is not set";
  my $rc_file = $ENV{'_NRBW_RC'} or die "ndb_restart_bg_rc is not set";
  my $start = time();
  while (! -s $rc_file) {
    die "Timeout waiting for the restart command of node $node\n"
      if time() - $start > 240;
    select(undef, undef, undef, 0.2);
  }
  open(my $in, '<', $rc_file) or die "open $rc_file: $!";
  my $rc = <$in>;
  close($in);
  chomp($rc);
  die "The restart command of node $node failed with exit code $rc\n"
    if $rc != 0;
EOF
--remove_file $ndb_restart_bg_rc
--exec $NDB_WAITER --wait-nodes=$ndb_restart_bg_node --not-started --timeout=60 >> $NDB_TOOLS_OUTPUT
