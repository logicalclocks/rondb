# Sends "set $SWITCH active" with active: $SWITCH_ACTIVE (0 or 1), or
# "get $SWITCH active" when SWITCH_ACTIVE is get, to the first mgmd of
# NDB_CONNECTSTRING, and prints the request (">>> ") and the reply ("<<< ",
# the blank line that ends it included) as mgmd wrote them. SWITCH is
# "rate limits" or "quotas".
--perl
use strict;
use IO::Socket::INET;

my $cs = $ENV{'NDB_CONNECTSTRING'} or die "NDB_CONNECTSTRING not set";
my ($host, $port) = split(/:/, (split(/[;,]/, $cs))[0]);
my $sock = IO::Socket::INET->new(PeerAddr => $host, PeerPort => $port,
                                 Proto => 'tcp')
  or die "Cannot connect to $host:$port: $!";
my $switch = $ENV{'SWITCH'};
my $active = $ENV{'SWITCH_ACTIVE'};
my @request = $active eq 'get'
  ? ("get $switch active")
  : ("set $switch active", "active: $active");
print ">>> $_\n" for @request;
print $sock join("\n", @request) . "\n\n";
while (defined(my $line = <$sock>)) {
  chomp $line;
  print "<<< $line\n";
  last if $line eq '';
}
EOF
