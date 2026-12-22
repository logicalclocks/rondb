# suite/ndb_ttl/include/ttl_lcp_log.inc
#
# Follows what error insert 5115 (DBLQH) writes to the logs of the data
# nodes. The step is given in the environment variable TTL_LCP_STEP:
#
#   let TTL_LCP_STEP= mark;
#     Remember where the logs end now. Later steps only look at what is
#     written after this.
#   let TTL_LCP_STEP= wait_delay;
#     Wait until every data node has delayed a BACKUP_FRAGMENT_CONF: its
#     LCP is held at the table of the error insert.
#   let TTL_LCP_STEP= wait_resume;
#     Wait until every data node has resumed an ALTER TABLE commit that
#     waited for the LCP.
#
# The wait steps print one line when the condition holds and stop the test
# after 120 seconds without it.

--perl
use strict;
use warnings;

my $step = $ENV{TTL_LCP_STEP} or die "TTL_LCP_STEP is not set";
my $vardir = $ENV{MYSQLTEST_VARDIR} or die "MYSQLTEST_VARDIR is not set";
my @logs = sort glob("$vardir/mysql_cluster.1/ndbd.*/ndbd.log");
die "no data node logs under $vardir/mysql_cluster.1" unless @logs;
my $marks = "$vardir/tmp/ttl_lcp_log.marks";

if ($step eq 'mark') {
  open(my $m, '>', $marks) or die "$marks: $!";
  foreach my $log (@logs) {
    print $m (-s $log), "\t$log\n";
  }
  close($m);
  exit(0);
}

my $pattern;
my $text;
if ($step eq 'wait_delay') {
  $pattern = qr/Delaying BACKUP_FRAGMENT_CONF for table \d+ \(error insert 5115\)/;
  $text = "the LCP is held at the table";
} elsif ($step eq 'wait_resume') {
  $pattern = qr/Resumed the ALTER TABLE commit that waited for the LCP of table \d+ \(error insert 5115\)/;
  $text = "the ALTER TABLE commit waited for the LCP";
} else {
  die "unknown TTL_LCP_STEP '$step'";
}

my %start;
open(my $m, '<', $marks) or die "$marks: $!";
while (my $line = <$m>) {
  chomp($line);
  my ($pos, $log) = split(/\t/, $line, 2);
  $start{$log} = $pos;
}
close($m);

my $deadline = time() + 120;
while (1) {
  my $missing = 0;
  foreach my $log (@logs) {
    my $found = 0;
    open(my $f, '<', $log) or die "$log: $!";
    seek($f, (defined($start{$log}) ? $start{$log} : 0), 0);
    while (my $line = <$f>) {
      if ($line =~ $pattern) {
        $found = 1;
        last;
      }
    }
    close($f);
    $missing++ unless $found;
  }
  last if $missing == 0;
  if (time() > $deadline) {
    die "Timed out in step $step: $missing of " . scalar(@logs) .
        " data node logs have no such line";
  }
  select(undef, undef, undef, 0.2);
}
print "all data nodes: $text\n";
EOF
