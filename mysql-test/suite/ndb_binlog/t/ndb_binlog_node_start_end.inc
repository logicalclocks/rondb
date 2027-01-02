# ==== Purpose ====
#
# Last part of each case in ndb_binlog_node_start_failure. Waits until both data
# nodes are started, ends the writes and checks that every row in test.t1 is in
# the binlog of the first MySQL server.
#
# ==== Usage ====
#
# --let $check_from = ID
# --source suite/ndb_binlog/t/ndb_binlog_node_start_end.inc
#
# Only rows with a higher id than $check_from are checked.
#
# A row can be in the binlog twice. When a data node fails, the node that takes
# over sends all the changes of an epoch that is not complete, also those that
# the failed node has sent.

--exec $NDB_WAITER --timeout=300 >> $NDB_TOOLS_OUTPUT

--disable_query_log
connection server2;
UPDATE test.control SET stop = 1;
connection writer;
--reap
connection server1;
INSERT INTO test.t1 (pad) VALUES ('');
--source suite/ndb/include/ndb_binlog_wait_own_changes.inc

--let $_datadir= `SELECT @@datadir`
--let _NODE_START_BINLOG= $MYSQLTEST_VARDIR/tmp/ndb_binlog_node_start.txt
--let _NODE_START_IDS= $MYSQLTEST_VARDIR/tmp/ndb_binlog_node_start_ids.txt
--exec $MYSQL_BINLOG --verbose --base64-output=decode-rows $_datadir/binlog.0* > $_NODE_START_BINLOG
--perl
  use strict;
  open(my $in, '<', $ENV{'_NODE_START_BINLOG'}) or die "open binlog: $!";
  open(my $out, '>', $ENV{'_NODE_START_IDS'}) or die "open ids: $!";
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
--eval LOAD DATA LOCAL INFILE '$_NODE_START_IDS' INTO TABLE test.binlog_ids
--eval SELECT COUNT(*) > 100 AS enough_rows_written FROM test.t1
--eval SELECT COUNT(*) AS rows_missing_in_binlog FROM test.t1 LEFT JOIN test.binlog_ids USING (id) WHERE binlog_ids.id IS NULL AND t1.id > $check_from
DROP TEMPORARY TABLE test.binlog_ids;
--remove_file $_NODE_START_BINLOG
--remove_file $_NODE_START_IDS
--enable_query_log
