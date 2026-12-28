# ==== Purpose ====
#
# Wait for an ndb_waiter that the test runs in the background, started as
#
#   --exec_in_background sh -c "$NDB_WAITER <options> > OUT 2>&1; echo \$? > RC" > /dev/null 2>&1
#
# OUT gets the output of ndb_waiter, RC gets its exit code when it exits.
#
# ==== Usage ====
#
# --let $ndb_waiter_bg_out = OUT
# --let $ndb_waiter_bg_rc = RC
# [--let $ndb_waiter_bg_pattern = PERL_REGEX]
# [--let $ndb_waiter_bg_timeout = SECONDS]
# --source suite/ndb/include/ndb_waiter_bg_wait.inc
#
# Parameters:
#
#   $ndb_waiter_bg_pattern
#     If set, return when a line of OUT matches the pattern. The test fails
#     if ndb_waiter exits before that. Do not end the pattern with a dollar
#     sign, mysqltest reads that as a variable.
#
#     If not set, return when ndb_waiter has exited, and print its exit code
#     and the "Node <id>: <state>" lines of OUT.
#
#   $ndb_waiter_bg_timeout
#     The test fails if the wait takes more than this many seconds.
#     Default 180.
#
# $ndb_waiter_bg_pattern and $ndb_waiter_bg_timeout are cleared on return.

--let _NWB_OUT = $ndb_waiter_bg_out
--let _NWB_RC = $ndb_waiter_bg_rc
--let _NWB_PATTERN = $ndb_waiter_bg_pattern
--let _NWB_TIMEOUT = $ndb_waiter_bg_timeout

--perl
  use strict;
  my $out_file = $ENV{'_NWB_OUT'} or die "ndb_waiter_bg_out is not set";
  my $rc_file = $ENV{'_NWB_RC'} or die "ndb_waiter_bg_rc is not set";
  my $pattern = $ENV{'_NWB_PATTERN'};
  $pattern = '' unless defined $pattern;
  my $timeout = $ENV{'_NWB_TIMEOUT'} || 180;

  sub read_file {
    my ($name) = @_;
    open(my $fh, '<', $name) or return '';
    local $/ = undef;
    my $text = <$fh>;
    close($fh);
    return defined $text ? $text : '';
  }

  sub fail {
    my ($why) = @_;
    print "$why\n";
    print "Output of ndb_waiter:\n", read_file($out_file);
    die "$why\n";
  }

  my $start = time();
  my $text = '';
  while (1) {
    # Check for exit before reading the output, the output is then complete
    my $exited = (-s $rc_file) ? 1 : 0;
    $text = read_file($out_file);
    if ($pattern ne '') {
      last if $text =~ /$pattern/m;
      fail("ndb_waiter exited before its output matched /$pattern/")
        if $exited;
    } else {
      last if $exited;
    }
    fail("Timeout waiting for ndb_waiter") if time() - $start > $timeout;
    select(undef, undef, undef, 0.2);
  }

  if ($pattern eq '') {
    my $rc = read_file($rc_file);
    $rc =~ s/\s+$//;
    print "ndb_waiter exit code: $rc\n";
    foreach my $line (split(/\n/, $text)) {
      print "$line\n" if $line =~ /^Node \d+: /;
    }
  }
EOF

--let $ndb_waiter_bg_pattern =
--let $ndb_waiter_bg_timeout =
