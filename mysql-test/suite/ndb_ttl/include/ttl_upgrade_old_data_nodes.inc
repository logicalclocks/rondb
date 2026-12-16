# suite/ndb_ttl/include/ttl_upgrade_old_data_nodes.inc
#
# For the upgrade tests of an insert over an expired row.
#
# Skips the test unless ndbmtd_v2 is older than the first version of its
# series where such an insert resets the columns it does not set: 26.02.17
# in the 26.02 series, 26.10.2 in the 26.10 series. Fails the test
# if a data node does not run ndbmtd_v2: the cluster must start on the old
# version.
#
# Also fails the test if ndbmtd_v2 reports an older version but was built
# from source that has the change. Such a node is not an old node: as
# primary replica it resets the columns as soon as its backup replica runs
# a version with the change, and the rows written in the mixed cluster come
# out half reset.
# ndbmtd_v2 must be built from the old source.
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
my $capable = ($maj > 26) || ($maj == 26 && $min == 2 && $rel >= 17)
  || ($maj == 26 && $min == 10 && $rel >= 2);

# A binary that has the change names the LQHKEYREQ flag in its signal
# printer (LqhKey.cpp), so the name is in the file.
my $has_change = 0;
open(my $bin, '<:raw', $exe) or die "Unable to read $exe: $!";
{
  local $/ = \1048576;
  my $tail = '';
  while (my $chunk = <$bin>) {
    if (($tail . $chunk) =~ /TTLInsertAsInsert/) {
      $has_change = 1;
      last;
    }
    $tail = length($chunk) > 32 ? substr($chunk, -32) : $chunk;
  }
}
close($bin);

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
    "--skip Requires an ndbmtd_v2 binary older than 26.02.17 or, in the "
    . "26.10 series, 26.10.2\n";
} elsif ($has_change) {
  print $include "--die ndbmtd_v2 reports $maj.$min.$rel but has the "
    . "26.02.17 change (TTLInsertAsInsert), build it from the old source\n";
} elsif ($data_nodes == 0 || $old_nodes != $data_nodes) {
  print $include "--die $old_nodes of $data_nodes data nodes run "
    . "ndbmtd_v2 at the start of the test, all of them must\n";
}
close($include);
EOF
--source $MYSQLTEST_VARDIR/tmp/ttl_upgrade_old_data_nodes.inc
--remove_file $MYSQLTEST_VARDIR/tmp/ttl_upgrade_old_data_nodes.inc
