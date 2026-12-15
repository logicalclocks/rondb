# ronsql_cli_held_close.inc -- RONDB-1124 (ronsql_release_plan.md B2.7):
# end a ronsql_cli statement with --timeout-ms 1000 while an error insert
# holds its CTE work, and check that ronsql_cli ends while the insert is
# still set: the close of the query must not wait for the held work.
#
#   CC_INSERT  the DBLQH error insert that holds the work, set here
#   CC_QUERY   the statement
#   CC_OUT, CC_ERR  files for ronsql_cli's stdout and stderr
#
# ronsql_cli runs in the background.  Its wait ends with NDB error 4043 at
# the deadline; its close then has to end the held work (K1 in the CTE
# stage, the close check of K3 in the CTE loops), so ronsql_cli ends long
# before the work would.  The insert is cleared only after ronsql_cli
# ended, or after 10 s if it did not.  Prints whether it ended in time,
# its exit code, ronsql_cli's stdout if it wrote any (it should not: the
# statement fails before its result), and the lines that name the error.
--perl
use strict;
use warnings;
use POSIX qw(:sys_wait_h);
use Text::ParseWords qw(shellwords);
use Time::HiRes qw(time sleep);

my $insert = $ENV{CC_INSERT};
my $out = $ENV{CC_OUT};
my $err = $ENV{CC_ERR};
my @mysql = shellwords($ENV{MYSQL});
my $scan_sql = "SELECT COALESCE(SUM(used), 0) FROM ndbinfo.ndb\$pools "
             . "WHERE pool_name = 'TC Scan Record'";

sub scan_records_in_use {
  open(my $ph, '-|', @mysql, '-N', '-B', '-e', $scan_sql) or return -1;
  my $v = <$ph>;
  close($ph);
  return -1 unless defined $v;
  chomp $v;
  return $v =~ /^\d+$/ ? int($v) : -1;
}

sub err_text {
  open(my $fh, '<', $err) or return '';
  local $/;
  my $t = <$fh>;
  close($fh);
  return defined $t ? $t : '';
}

sub set_insert {
  my ($n) = @_;
  return system("$ENV{NDB_MGM} -e \"all error $n\" > /dev/null 2>&1") == 0;
}

sub wait_exit {
  my ($pid, $seconds) = @_;
  my $until = time() + $seconds;
  while (time() < $until) {
    return $? if waitpid($pid, WNOHANG) == $pid;
    sleep(0.05);
  }
  return -1;
}

# The previous statement's scan record is released after it returned.
my $idle_deadline = time() + 60;
while (scan_records_in_use() != 0) {
  die "ronsql_cli_held_close: a DBTC scan record was in use before the run\n"
    if time() > $idle_deadline;
  sleep(0.1);
}

unless (set_insert($insert)) {
  set_insert(0);
  die "ronsql_cli_held_close: all error $insert failed\n";
}

my @cmd = ($ENV{RONSQL_CLI_EXE}, '--connect-string', $ENV{NDB_CONNECTSTRING},
           '-D', 'test', '--timeout-ms', '1000', '-e', $ENV{CC_QUERY});

my $pid = fork();
unless (defined $pid) {
  set_insert(0);
  die "ronsql_cli_held_close: fork failed: $!\n";
}
if ($pid == 0) {
  open(STDOUT, '>', $out) or POSIX::_exit(126);
  open(STDERR, '>', $err) or POSIX::_exit(126);
  exec { $cmd[0] } @cmd or POSIX::_exit(127);
}

# The deadline is 1 s after the start; the held work would take 30 s or
# until the insert is cleared.
my $status = wait_exit($pid, 10);
set_insert(0);
if ($status >= 0) {
  print "ronsql_cli ended within 10 s, the insert still set\n";
} else {
  print "ronsql_cli did not end within 10 s with the insert set\n";
  $status = wait_exit($pid, 120);
}
if ($status < 0) {
  kill('KILL', $pid);
  waitpid($pid, 0);
  print "ronsql_cli did not end within 120 s after the insert was cleared\n";
} elsif ($status & 127) {
  print "ronsql_cli ended by signal " . ($status & 127) . "\n";
} else {
  print "exit code " . ($status >> 8) . "\n";
}
if (-s $out) {
  print "stdout:\n";
  if (open(my $of, '<', $out)) {
    print while <$of>;
    close($of);
  }
} else {
  print "no rows were printed\n";
}
foreach my $line (split /\n/, err_text()) {
  print "$line\n"
    if $line =~ /^(Join query failed:|Pass-through query failed:|ronsql_cli caught)/;
}
unlink($out, $err);
EOF
