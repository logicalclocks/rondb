# ==== Purpose ====
#
# Count the lines in the log files of the data nodes that match a pattern.
#
# ==== Usage ====
#
# --let $ndb_log_pattern = PERL REGEX
# --source suite/ndb/include/ndb_count_data_node_log.inc
# --echo $ndb_log_count
#
# The logs keep the lines of earlier tests with the same data directory. To
# check that a test did not cause a line, compare the count with the one from
# its start.

--let _NDB_LOG_PATTERN = $ndb_log_pattern

--perl
  use strict;
  my $vardir = $ENV{'MYSQLTEST_VARDIR'} or die "MYSQLTEST_VARDIR not set";
  my $pattern = $ENV{'_NDB_LOG_PATTERN'} or die "ndb_log_pattern is not set";
  my $files = 0;
  my $lines = 0;
  foreach my $node (1 .. 48) {
    open(my $fh, '<', "$vardir/mysql_cluster.1/ndbd.$node/ndbd.log")
      or next;
    $files++;
    $lines += grep { /$pattern/ } <$fh>;
    close($fh);
  }
  die "No log file of a data node found" unless $files;
  open(my $out, '>', "$vardir/tmp/ndb_log_count.inc") or die;
  print $out "--let \$ndb_log_count = $lines\n";
  close($out);
EOF
--source $MYSQLTEST_VARDIR/tmp/ndb_log_count.inc
--remove_file $MYSQLTEST_VARDIR/tmp/ndb_log_count.inc
