# suite/ndb/include/ndb_mixed_version_nodes.inc
#
# Print for each data node whether it runs the old version (ndbmtd_v2) or
# the new one (ndbmtd):
#
#   node 1: new version
#   node 2: old version, master
#
# The master is printed only when the versions are mixed: with one version
# it does not matter which node it is.
#
# Source include/have_ndbmtd_v2.inc before this file. All data nodes must be
# started.

--perl
use strict;

sub binary_version {
  my ($name) = @_;
  my $exe = $ENV{$name} or die "$name not set";
  my $out = `"$exe" --version`;
  $out =~ /RonDB-(\d+)\.(\d+)\.(\d+)/
    or die "Unable to parse the version of $exe: $out";
  return sprintf("%d.%d.%d", $1, $2, $3);
}

my $old = binary_version('NDBMTD_V2_EXE');
my $new = binary_version('NDBMTD_EXE');

# A data node line of "show", the star is the master:
#   id=1    @127.0.0.1  (RonDB-26.02.18, Nodegroup: 0, *)
my $mgm = $ENV{'NDB_MGM'} or die "NDB_MGM not set";
my $show = `$mgm -e show 2>&1`;
my @nodes;
my %versions;
for my $line (split /\n/, $show) {
  if ($line =~ /^id=(\d+).*RonDB-(\d+)\.(\d+)\.(\d+), Nodegroup/) {
    my $id = $1;
    my $version = sprintf("%d.%d.%d", $2, $3, $4);
    my $text = $version eq $old ? "old version" :
               $version eq $new ? "new version" : "version $version";
    my $master = ($line =~ /, \*\)/) ? 1 : 0;
    push @nodes, [$id, $text, $master];
    $versions{$version} = 1;
  }
}
print "No started data node in the output of show:\n$show\n" if (!@nodes);
my $mixed = keys(%versions) > 1;
for my $node (sort { $a->[0] <=> $b->[0] } @nodes) {
  my ($id, $text, $master) = @$node;
  print "node $id: $text", ($mixed && $master) ? ", master" : "", "\n";
}
EOF
