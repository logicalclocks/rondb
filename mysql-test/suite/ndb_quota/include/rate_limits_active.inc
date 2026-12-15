# Sends "set rate limits active" with active: $RATE_LIMITS_ACTIVE (0 or 1),
# or "get rate limits active" when RATE_LIMITS_ACTIVE is get, to the first
# mgmd of NDB_CONNECTSTRING, and prints the request (">>> ") and the reply
# ("<<< ", the blank line that ends it included) as mgmd wrote them.
--perl
use strict;
use IO::Socket::INET;

my $cs = $ENV{'NDB_CONNECTSTRING'} or die "NDB_CONNECTSTRING not set";
my ($host, $port) = split(/:/, (split(/[;,]/, $cs))[0]);
my $sock = IO::Socket::INET->new(PeerAddr => $host, PeerPort => $port,
                                 Proto => 'tcp')
  or die "Cannot connect to $host:$port: $!";
my $active = $ENV{'RATE_LIMITS_ACTIVE'};
my @request = $active eq 'get'
  ? ('get rate limits active')
  : ('set rate limits active', "active: $active");
print ">>> $_\n" for @request;
print $sock join("\n", @request) . "\n\n";
while (defined(my $line = <$sock>)) {
  chomp $line;
  print "<<< $line\n";
  last if $line eq '';
}
EOF
