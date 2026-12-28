# ==== Purpose ====
#
# Last part of each case in ndb_binlog_node_stop_failure_3rpl. Waits until node
# 1 has stopped, starts it again, ends the writes and checks that every row in
# test.t1 is in the binlog.
#
# Node 1 must have been told to restart with -n, see
# ndb_binlog_node_stop_begin.inc. If it crashes instead of stopping, its angel
# starts it at once, and the restart command fails.
#
# A row can be in the binlog twice. When a data node fails, the node that takes
# over sends all the changes of an epoch that is not complete, also those that
# the failed node has sent.

# Wait for the restart command before node 1 is started. ndb_mgmd looks only
# once a second for whether the node is not started. If it is started before
# that is seen, ndb_mgmd goes on waiting for 120 seconds, and can not be stopped
# in the meantime.
--perl
  use strict;
  my $rc_file = $ENV{'_NODE_STOP_RC'} or die "_NODE_STOP_RC is not set";
  my $start = time();
  while (! -s $rc_file) {
    die "Timeout waiting for the restart command of node 1\n"
      if time() - $start > 240;
    select(undef, undef, undef, 0.2);
  }
  open(my $in, '<', $rc_file) or die "open $rc_file: $!";
  my $rc = <$in>;
  close($in);
  chomp($rc);
  die "The restart command of node 1 failed with exit code $rc\n" if $rc != 0;
EOF
--remove_file $_NODE_STOP_RC
--exec $NDB_WAITER --wait-nodes=1 --not-started --timeout=60 >> $NDB_TOOLS_OUTPUT
--exec $NDB_MGM -e "1 start" >> $NDB_TOOLS_OUTPUT
--exec $NDB_WAITER --timeout=300 >> $NDB_TOOLS_OUTPUT

--disable_query_log
connection server1;
UPDATE test.control SET stop = 1;
connection writer;
--reap
connection server1;
INSERT INTO test.t1 (v) VALUES (0);
--source suite/ndb/include/ndb_binlog_wait_own_changes.inc

--let $_datadir= `SELECT @@datadir`
--let _NODE_STOP_BINLOG= $MYSQLTEST_VARDIR/tmp/ndb_binlog_node_stop.txt
--let _NODE_STOP_IDS= $MYSQLTEST_VARDIR/tmp/ndb_binlog_node_stop_ids.txt
--exec $MYSQL_BINLOG --verbose --base64-output=decode-rows $_datadir/binlog.0* > $_NODE_STOP_BINLOG
--perl
  use strict;
  open(my $in, '<', $ENV{'_NODE_STOP_BINLOG'}) or die "open binlog: $!";
  open(my $out, '>', $ENV{'_NODE_STOP_IDS'}) or die "open ids: $!";
  my $in_t1 = 0;
  while (my $line = <$in>) {
    if ($line =~ /^### (INSERT INTO|UPDATE|DELETE FROM) /) {
      $in_t1 = $line =~ /^### INSERT INTO `test`\.`t1`/;
    } elsif ($in_t1 && $line =~ /^###   \@1=(\d+)/) {
      print $out "$1\n";
    }
  }
  close($in);
  close($out) or die "close ids: $!";
EOF

CREATE TEMPORARY TABLE test.binlog_ids (id INT NOT NULL, KEY (id)) ENGINE=MyISAM;
--eval LOAD DATA LOCAL INFILE '$_NODE_STOP_IDS' INTO TABLE test.binlog_ids
SELECT COUNT(*) AS rows_missing_in_binlog
FROM test.t1 LEFT JOIN test.binlog_ids USING (id)
WHERE binlog_ids.id IS NULL;
DROP TEMPORARY TABLE test.binlog_ids;
--remove_file $_NODE_STOP_BINLOG
--remove_file $_NODE_STOP_IDS
--enable_query_log
