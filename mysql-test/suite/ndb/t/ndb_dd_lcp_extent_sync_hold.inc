# ndb_dd_lcp_extent_sync_hold.inc
#
# Start an LCP and wait until it is held at its end: in every LDM of every
# data node the LCPs of all fragments are complete, but the extent pages are
# not synched. No new LCP can start while an LCP is held.
#
# Parameters, as environment variables:
#   let LCP_HOLD_ERROR= 11010;
#     Hold the next LCP. No LCP may be ongoing.
#   let LCP_HOLD_ERROR= 11011;
#     Let the LCP that is held now complete, and hold the next one.
#   let LCP_HOLD_LDMS= <number of LDMs in all data nodes>;

--perl
use strict;
use warnings;

my $error = $ENV{LCP_HOLD_ERROR} or die "LCP_HOLD_ERROR is not set";
my $ldms = $ENV{LCP_HOLD_LDMS} or die "LCP_HOLD_LDMS is not set";
my $mgm = $ENV{NDB_MGM} or die "NDB_MGM is not set";
my $output = $ENV{NDB_TOOLS_OUTPUT} or die "NDB_TOOLS_OUTPUT is not set";
my $vardir = $ENV{MYSQLTEST_VARDIR} or die "MYSQLTEST_VARDIR is not set";

my @logs = sort glob("$vardir/mysql_cluster.1/ndbd.*/ndbd.log");
die "no data node logs under $vardir/mysql_cluster.1" unless @logs;

# Only look at what is written to the logs from here on.
my %start;
foreach my $log (@logs) {
  $start{$log} = -s $log;
}

foreach my $command ("all error $error", "all dump 7099") {
  system("$mgm -e \"$command\" >> $output 2>&1") == 0
    or die "ndb_mgm -e \"$command\" failed";
}

my $deadline = time() + 120;
while (1) {
  my %held;
  foreach my $log (@logs) {
    open(my $f, '<', $log) or die "$log: $!";
    seek($f, $start{$log}, 0);
    while (my $line = <$f>) {
      if ($line =~ /Hold the sync of extent pages at the end of the LCP for LDM (\d+) /) {
        $held{"$log $1"} = 1;
      }
    }
    close($f);
  }
  last if scalar(keys %held) == $ldms;
  if (time() > $deadline) {
    die "Timed out: " . scalar(keys %held) . " of $ldms LDMs hold the LCP";
  }
  select(undef, undef, undef, 0.2);
}
print "The LCP is held at its end in all LDMs\n";
EOF
