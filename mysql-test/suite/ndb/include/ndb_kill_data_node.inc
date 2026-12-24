# ==== Purpose ====
#
# Kill the process of a data node with SIGKILL, so that the node fails with
# no shutdown of its own. No management server is needed for it.
#
# mysql-test-run.pl monitors the angel process of a data node. The process
# killed here is the child of the angel, which is the data node itself. The
# angel stays if the node has StopOnError=0. It starts a new child when it
# has contact with a management server.
#
# ==== Usage ====
#
# --let $ndb_kill_data_node = NODE_ID
# --source suite/ndb/include/ndb_kill_data_node.inc
#
# Requirements:
#
#   - StopOnError=0 for the data node. Otherwise the angel exits too and
#     mysql-test-run.pl fails the test.
#   - The node id equals the number of the data node in the config of the
#     test: [cluster_config.ndbd.<NODE_ID>.1] has NodeId=<NODE_ID>. The
#     directory of the data node is found by that number.
#
# Nothing is done if the process has exited already. That is not an error:
# the test can use the include to make sure that a node is down.

--let _NDB_KILL_DATA_NODE = $ndb_kill_data_node

--perl
  use strict;
  my $vardir = $ENV{'MYSQLTEST_VARDIR'} or die "MYSQLTEST_VARDIR not set";
  my $node = $ENV{'_NDB_KILL_DATA_NODE'}
    or die "ndb_kill_data_node is not set";
  my $log = "$vardir/mysql_cluster.1/ndbd.$node/ndbd.log";

  # The angel logs the process id of each child that it starts
  open(my $fh, '<', $log) or die "open $log: $!";
  my $pid;
  while (my $line = <$fh>) {
    if ($line =~ /Wrote data node PID: (\d+) into pidfile/ ||
        $line =~ /Angel pid: \d+ started child: (\d+)/) {
      $pid = $1;
    }
  }
  close($fh);
  die "No process id of a data node in $log" unless $pid;

  if (kill(0, $pid)) {
    kill('KILL', $pid);
    my $start = time();
    while (kill(0, $pid)) {
      die "Timeout waiting for data node process $pid to exit"
        if time() - $start > 60;
      select(undef, undef, undef, 0.2);
    }
  }
EOF
