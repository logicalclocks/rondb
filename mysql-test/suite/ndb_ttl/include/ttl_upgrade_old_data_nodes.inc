# suite/ndb_ttl/include/ttl_upgrade_old_data_nodes.inc
#
# For the upgrade tests of an insert over an expired row.
#
# Skips the test unless ndbmtd_v2 is older than 26.02.17, the first version
# where such an insert resets the columns it does not set. Fails the test
# if a data node does not run ndbmtd_v2: the cluster must start on the old
# version.
#
# Source include/have_ndbmtd_v2.inc before this file.

--perl
use strict;
my $exe = $ENV{'NDBMTD_V2_EXE'} or die "NDBMTD_V2_EXE not set";
open(my $version_pipe, '-|', $exe, '--version')
  or die "Unable to run $exe --version: $!";
my $version = do { local $/; <$version_pipe> };
close($version_pipe) or die "$exe --version failed";
$version =~ /RonDB-(\d+)\.(\d+)\.(\d+)/
  or die "Unable to parse ndbmtd_v2 version: $version";
my ($maj, $min, $rel) = ($1, $2, $3);
# Mirror ndbd_ttl_insert_as_insert() in ndb_version.h
my $capable = ($maj > 26) || ($maj == 26 && $min == 2 && $rel >= 17);

# A data node line of "show" has the node's version and its node group:
#   id=1    @127.0.0.1  (RonDB-26.02.16, Nodegroup: 0, *)
my $mgm = $ENV{'NDB_MGM'} or die "NDB_MGM not set";
my $out = `$mgm -e show 2>&1`;
my $data_nodes = 0;
my $old_nodes = 0;
for my $line (split /\n/, $out) {
  if ($line =~ /^id=\d+.*RonDB-(\d+)\.(\d+)\.(\d+).*Nodegroup/) {
    $data_nodes++;
    $old_nodes++ if ($1 == $maj && $2 == $min && $3 == $rel);
  }
}

my $vardir = $ENV{'MYSQLTEST_VARDIR'} or die "MYSQLTEST_VARDIR not set";
open(my $include, '>', "$vardir/tmp/ttl_upgrade_old_data_nodes.inc")
  or die "$!";
if ($capable) {
  print $include
    "--skip Requires an ndbmtd_v2 binary older than 26.02.17\n";
} elsif ($data_nodes == 0 || $old_nodes != $data_nodes) {
  print $include "--die $old_nodes of $data_nodes data nodes run "
    . "ndbmtd_v2 at the start of the test, all of them must\n";
}
close($include);
EOF
--source $MYSQLTEST_VARDIR/tmp/ttl_upgrade_old_data_nodes.inc
--remove_file $MYSQLTEST_VARDIR/tmp/ttl_upgrade_old_data_nodes.inc
