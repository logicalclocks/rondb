# ==== Purpose ====
#
# Part of the test ndb_signal_no_block. Make a data node send a signal to a
# block that data node 1 does not have (error insert 9993), wait until node
# 1 has stopped for it, report the error it stopped with, and wait until
# node 1 has started again.
#
# ==== Usage ====
#
# --let $nb_sender = NODE_ID
# --let $nb_message = TEXT
# --let $nb_what = TEXT
# --source suite/ndb/include/ndb_signal_no_block_stop.inc
#
# Parameters:
#
#   $nb_sender
#     The data node that sends the signal to node 1. It can be node 1.
#
#   $nb_message
#     The error message that node 1 shall stop with, as in its error log
#     after "Message: ". It is taken as it is, not as a pattern.
#
#   $nb_what
#     What to call that error in the output.
#
# Node 1 must have StopOnError=0, so that its angel starts it again.

--let _NB_SENDER = $nb_sender
--let _NB_MESSAGE = $nb_message
--let _NB_WHAT = $nb_what

--perl
  use strict;
  my $vardir = $ENV{'MYSQLTEST_VARDIR'} or die "MYSQLTEST_VARDIR not set";
  my $ndb_mgm = $ENV{'NDB_MGM'} or die "NDB_MGM not set";
  my $tools_output = $ENV{'NDB_TOOLS_OUTPUT'}
    or die "NDB_TOOLS_OUTPUT not set";
  my $sender = $ENV{'_NB_SENDER'} or die "nb_sender is not set";
  my $message = $ENV{'_NB_MESSAGE'} or die "nb_message is not set";
  my $what = $ENV{'_NB_WHAT'} or die "nb_what is not set";
  my $error_log = "$vardir/mysql_cluster.1/ndbd.1/ndb_1_error.log";

  sub read_file {
    my ($name) = @_;
    open(my $fh, '<', $name) or return '';
    local $/ = undef;
    my $text = <$fh>;
    close($fh);
    return defined $text ? $text : '';
  }

  # Each entry of the error log ends with ***EOM***
  sub error_entries {
    my @entries = grep { /^Error: \d+/m }
                  split(/\*\*\*EOM\*\*\*/, read_file($error_log));
    return @entries;
  }

  # The entries are counted before the signal is sent: node 1 stops more
  # than once in the test, and the test can be repeated
  my $errors = scalar(error_entries());
  system("$ndb_mgm -e \"$sender ERROR 9993 1\" >> $tools_output 2>&1") == 0
    or die "ndb_mgm failed";

  # The node writes its error log before it stops
  my $start = time();
  my @entries = error_entries();
  while (scalar(@entries) == $errors) {
    if (time() - $start > 60) {
      print "Node 1 did not stop\n";
      exit(0);
    }
    select(undef, undef, undef, 0.2);
    @entries = error_entries();
  }
  my $entry = $entries[-1];

  if ($entry =~ /^Message: \Q$message\E \(/m) {
    print "Node 1 stopped with $what\n";
  } else {
    print "Node 1 did not stop with $what\n";
    foreach my $line (split(/\n/, $entry)) {
      print "$line\n" if $line =~ /^(Message|Error|Error object): /;
    }
  }
  if ($entry =~ /^Error data: Signal ARBIT_CHOOSEREQ \(GSN: \d+, Length: 1, Sections: 1\) from node $sender .* to block number 4002 /m) {
    print "The error data names the signal, the sender and the block number\n";
  } else {
    foreach my $line (split(/\n/, $entry)) {
      print "$line\n" if $line =~ /^Error data: /;
    }
  }

  # Wait until the management server has seen node 1 stop. ndb_waiter
  # below then waits for a node that is down or on its way up, and not
  # for one that is still reported as started.
  #
  # The management server is asked, the log of the node is not read:
  # what the angel and the new data node process write to it after a
  # restart cannot be relied on.
  $start = time();
  while (1) {
    my $status = `$ndb_mgm -e "1 STATUS" 2>&1`;
    last if $status =~ /^Node 1: /m && $status !~ /^Node 1: started/m;
    if (time() - $start > 120) {
      print "The management server did not see node 1 stop\n";
      exit(0);
    }
    select(undef, undef, undef, 0.2);
  }
EOF

# The angel starts node 1 again
--exec $NDB_WAITER --timeout=300 >> $NDB_TOOLS_OUTPUT
