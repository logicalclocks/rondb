# ==== Purpose ====
#
# Wait until a pattern is found in the log files of the data nodes. Fails
# the test if that takes more than 60 seconds.
#
# ==== Usage ====
#
# --let $ndb_log_pattern = PERL REGEX
# [--let $ndb_log_min_nodes = NUMBER]
# --source suite/ndb/include/ndb_wait_data_node_log.inc
#
# Parameters:
#
#   $ndb_log_min_nodes
#     The pattern must be in the logs of at least so many data nodes.
#     Default 1.
#
# The logs keep the lines of earlier tests with the same data directory. Use
# a pattern that only the current test can have written.

if (!$ndb_log_min_nodes)
{
  --let $ndb_log_min_nodes = 1
}
--let _NDB_LOG_PATTERN = $ndb_log_pattern
--let _NDB_LOG_MIN_NODES = $ndb_log_min_nodes

--perl
  use strict;
  my $vardir = $ENV{'MYSQLTEST_VARDIR'} or die "MYSQLTEST_VARDIR not set";
  my $pattern = $ENV{'_NDB_LOG_PATTERN'} or die "ndb_log_pattern is not set";
  my $min_nodes = $ENV{'_NDB_LOG_MIN_NODES'};
  my $start = time();
  while (1) {
    my $nodes = 0;
    foreach my $node (1 .. 48) {
      open(my $fh, '<', "$vardir/mysql_cluster.1/ndbd.$node/ndbd.log")
        or next;
      my $hits = grep { /$pattern/ } <$fh>;
      close($fh);
      $nodes++ if $hits;
    }
    last if $nodes >= $min_nodes;
    die "'$pattern' is in $nodes data node logs, expected $min_nodes"
      if time() - $start > 60;
    select(undef, undef, undef, 0.2);
  }
EOF
--let $ndb_log_min_nodes =
