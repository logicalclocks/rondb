# ronsql_rdrs_timeout.inc -- RONDB-1124 (ronsql_release_plan.md B2.4,
# B2.5): send ST_QUERY to /ronsql of the first rdrs instance
# ($RDRS_NOKEY_*), perhaps with an X-RonSQL-Timeout-Ms header, and print
# the answer.
#
#   ST_QUERY             the statement
#   ST_TIMEOUT_HEADER    the header's value, or "none" for no header
#   ST_CLEAR_AFTER_MS    0: the request runs as it is.  N > 0: the caller
#                        set ERROR_INSERT 5171, which holds the merge of a
#                        join aggregation, and the insert is cleared N ms
#                        after the request was sent.  The statement ends
#                        at its deadline, but its close waits for the
#                        held merge; the deadline watcher answers 504 at
#                        the deadline all the same (B2.5).  Returns once
#                        no DBTC scan record is in use, so that the
#                        statement has closed.
#   ST_ANSWER_WITHIN_MS  0, or N: also print whether the answer came
#                        within N ms of sending the request.
#   ST_HOLD_HEADER       "none", or the X-RonSQL-Timeout-Ms of a holding
#                        statement (ST_QUERY again) that is sent first and
#                        takes the one RonSQL worker: the request above is
#                        sent once a DBTC scan record has been in use for
#                        5 polls in a row, so it waits in the queue.  Its
#                        answer is printed after the request's.
#
# Prints the HTTP status, the X-RonSQL-Error-Class and X-RonSQL-NDB-Error
# headers when present, and the body: for 200 all of it, otherwise the
# lines that name the error ("[<class>] ..." and "Join query failed: ...").
--perl
use strict;
use warnings;
use POSIX qw(:sys_wait_h);
use Text::ParseWords qw(shellwords);
use Time::HiRes qw(time sleep);

my $tmp = $ENV{MYSQL_TMP_DIR};
my $body_file = "$tmp/st_body.json";
my $clear_after_ms = $ENV{ST_CLEAR_AFTER_MS};
my $within_ms = $ENV{ST_ANSWER_WITHIN_MS};
my $hold_header = $ENV{ST_HOLD_HEADER};
my @mysql = shellwords($ENV{MYSQL});
my $scan_sql = "SELECT COALESCE(SUM(used), 0) FROM ndbinfo.ndb\$pools "
             . "WHERE pool_name = 'TC Scan Record'";

open(my $bf, '>', $body_file) or die "ronsql_rdrs_timeout: $body_file: $!\n";
print $bf '{"query":"' . $ENV{ST_QUERY}
    . '","database":"test","outputFormat":"TEXT"}';
close($bf);

sub start_curl {
  my ($header, $out_file, $hdr_file) = @_;
  my @cmd = ('curl', '-s', '--max-time', '120', '-o', $out_file,
             '-D', $hdr_file, '-X', 'POST',
             '-H', 'Content-Type: application/json');
  push @cmd, ('-H', "X-RonSQL-Timeout-Ms: $header") if $header ne 'none';
  push @cmd, ("http://$ENV{RDRS_NOKEY_HOST}:$ENV{RDRS_NOKEY_PORT}/0.1.0/ronsql",
              '--data-binary', "\@$body_file");
  my $pid = fork();
  die "ronsql_rdrs_timeout: fork failed: $!\n" unless defined $pid;
  if ($pid == 0) {
    exec { $cmd[0] } @cmd or POSIX::_exit(127);
  }
  return $pid;
}

sub scan_records_in_use {
  open(my $ph, '-|', @mysql, '-N', '-B', '-e', $scan_sql) or return -1;
  my $v = <$ph>;
  close($ph);
  return -1 unless defined $v;
  chomp $v;
  return $v =~ /^\d+$/ ? int($v) : -1;
}

sub clear_insert {
  system("$ENV{NDB_MGM} -e \"all error 0\" > /dev/null 2>&1");
}

sub print_answer {
  my ($out_file, $hdr_file) = @_;
  my $status = '?';
  my %hdr;
  if (open(my $hf, '<', $hdr_file)) {
    while (my $line = <$hf>) {
      $line =~ s/\r?\n$//;
      $status = $1 if $line =~ m{^HTTP/[0-9.]+ (\d+)};
      $hdr{lc($1)} = $2 if $line =~ /^([^:]+):\s*(.*)$/;
    }
    close($hf);
  }
  print "http status $status\n";
  print "class " . lc($hdr{'x-ronsql-error-class'}) . "\n"
    if defined $hdr{'x-ronsql-error-class'};
  print "ndb error $hdr{'x-ronsql-ndb-error'}\n"
    if defined $hdr{'x-ronsql-ndb-error'};
  if (open(my $of, '<', $out_file)) {
    while (my $line = <$of>) {
      if ($status eq '200' || $line =~ /^(\[[a-z]+\] |Join query failed: )/) {
        print $line;
      }
    }
    close($of);
  }
  unlink($out_file, $hdr_file);
}

# A holding statement first, which takes the one worker.
my $hold_pid = 0;
if ($hold_header ne 'none') {
  $hold_pid = start_curl($hold_header, "$tmp/st_hold_out", "$tmp/st_hold_hdrs");
  my $busy_polls = 0;
  my $busy_deadline = time() + 60;
  while ($busy_polls < 5) {
    if (time() > $busy_deadline) {
      clear_insert();
      die "ronsql_rdrs_timeout: the holding statement did not start\n";
    }
    $busy_polls = scan_records_in_use() > 0 ? $busy_polls + 1 : 0;
    sleep(0.05);
  }
}

my $start = time();
my $pid = start_curl($ENV{ST_TIMEOUT_HEADER}, "$tmp/st_out", "$tmp/st_hdrs");
my $status = -1;
my $answered_ms = -1;
my $cleared = ($clear_after_ms == 0);
my $deadline = $start + 120;
while (time() < $deadline) {
  if ($status < 0 && waitpid($pid, WNOHANG) == $pid) {
    $status = $?;
    $answered_ms = int((time() - $start) * 1000);
  }
  if (!$cleared && (time() - $start) * 1000 >= $clear_after_ms) {
    clear_insert();
    $cleared = 1;
  }
  last if $status >= 0 && $cleared;
  sleep(0.02);
}
clear_insert() unless $cleared;
if ($status < 0) {
  kill('KILL', $pid);
  waitpid($pid, 0);
  print "curl did not end within 120 s\n";
} elsif ($status != 0) {
  print "curl failed with exit code " . ($status >> 8) . "\n";
}
print_answer("$tmp/st_out", "$tmp/st_hdrs");
if ($within_ms > 0 && $answered_ms >= 0) {
  if ($answered_ms <= $within_ms) {
    print "answered within $within_ms ms\n";
  } else {
    print "answered after $answered_ms ms, expected within $within_ms ms\n";
  }
}

if ($hold_pid != 0) {
  waitpid($hold_pid, 0);
  print "curl of the holding statement failed with exit code "
      . ($? >> 8) . "\n" if $? != 0;
  print "holding statement:\n";
  print_answer("$tmp/st_hold_out", "$tmp/st_hold_hdrs");
}
# With the insert, the statement answered at its deadline may still close
# after the clear: its held merge sees the clear at its next 100 ms round.
# Wait until its scan record is released, so that the next case's insert
# does not hold it again and keep the one RonSQL worker.
if ($clear_after_ms > 0) {
  my $idle_deadline = time() + 60;
  while (scan_records_in_use() != 0) {
    die "ronsql_rdrs_timeout: a DBTC scan record was still in use 60 s "
      . "after the insert was cleared\n" if time() > $idle_deadline;
    sleep(0.05);
  }
}
unlink($body_file);
EOF
