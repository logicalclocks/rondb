# Adds settings to the section RonDB of the config that include/rdrs2_write_config.inc wrote,
# in place of its ConnectionRetries.
#   RDRS2_CONFIG          the config file
#   RDRS2_RONDB_SETTINGS  the settings, as in JSON
--perl
  use strict;
  my $file = $ENV{'RDRS2_CONFIG'};
  open(my $in, '<', $file) or die "Cannot read $file: $!";
  my $config = do { local $/; <$in> };
  close $in;
  $config =~ s/"ConnectionRetries": \d+/$ENV{'RDRS2_RONDB_SETTINGS'}/
    or die "No ConnectionRetries in $file";
  open(my $out, '>', $file) or die "Cannot write $file: $!";
  print $out $config;
  close $out;
EOF
