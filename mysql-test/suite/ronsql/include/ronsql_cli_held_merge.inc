# ronsql_cli_held_merge.inc -- RONDB-1124 (ronsql_release_plan.md B2.3):
# end a ronsql_cli statement with a statement limit while ERROR_INSERT
# 5171 holds the merge of its join aggregation (the caller sets it), and
# print what ronsql_cli reports.
#
#   CT_MODE   timeout: --timeout-ms 1000
#             sigint:  SIGINT once the statement's scan is in DBTC
#   CT_QUERY  a main join aggregation
#   CT_OUT, CT_ERR  files for ronsql_cli's stdout and stderr
#
# ronsql_cli runs in the background.  Its wait ends with NDB error 4043 or
# 4044 ("(code 4043)" on stderr), but its close then waits for the held
# merge, so the insert is cleared at that point.  The SIGINT is sent only
# once a DBTC scan record has been in use for 5 polls in a row: ronsql_cli
# installs its handler after it connects, and the default action of a
# SIGINT while it connects ends it.  Its scan stays while the merge is
# held; a short scan of mysqld's (index statistics) does not.  Prints the
# exit code, ronsql_cli's stdout if it wrote any (it should not: the
# statement fails before its result, and the NDB API logs nothing for a
# scan that a statement limit closed), and the lines that name the error.
--perl
use strict;
use warnings;
use POSIX qw(:sys_wait_h);
use Text::ParseWords qw(shellwords);
use Time::HiRes qw(time sleep);

my $mode = $ENV{CT_MODE};
my $out = $ENV{CT_OUT};
my $err = $ENV{CT_ERR};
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

sub clear_insert {
  system("$ENV{NDB_MGM} -e \"all error 0\" > /dev/null 2>&1");
}

# The previous statement's scan record is released after it returned.
my $idle_deadline = time() + 60;
while (scan_records_in_use() != 0) {
  if (time() > $idle_deadline) {
    clear_insert();
    die "ronsql_cli_held_merge: a DBTC scan record was in use before the run\n";
  }
  sleep(0.1);
}

my @cmd = ($ENV{RONSQL_CLI_EXE}, '--connect-string', $ENV{NDB_CONNECTSTRING},
           '-D', 'test');
push @cmd, ('--timeout-ms', '1000') if $mode eq 'timeout';
push @cmd, ('-e', $ENV{CT_QUERY});

my $pid = fork();
die "ronsql_cli_held_merge: fork failed: $!\n" unless defined $pid;
if ($pid == 0) {
  open(STDOUT, '>', $out) or POSIX::_exit(126);
  open(STDERR, '>', $err) or POSIX::_exit(126);
  exec { $cmd[0] } @cmd or POSIX::_exit(127);
}

my $status = -1;
my $sent = 0;
my $busy_polls = 0;
my $deadline = time() + 120;
while (time() < $deadline) {
  if (waitpid($pid, WNOHANG) == $pid) {
    $status = $?;
    last;
  }
  last if err_text() =~ /\(code 404[34]\)/;
  if ($mode eq 'sigint' && !$sent) {
    $busy_polls = scan_records_in_use() > 0 ? $busy_polls + 1 : 0;
    if ($busy_polls >= 5) {
      kill('INT', $pid);
      $sent = 1;
    }
  }
  sleep(0.05);
}
# Let the close of the query end.
clear_insert();
if ($status < 0) {
  $deadline = time() + 120;
  while (time() < $deadline) {
    if (waitpid($pid, WNOHANG) == $pid) {
      $status = $?;
      last;
    }
    sleep(0.05);
  }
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
  print "$line\n" if $line =~ /^(Join query failed:|ronsql_cli caught)/;
}
unlink($out, $err);
EOF
