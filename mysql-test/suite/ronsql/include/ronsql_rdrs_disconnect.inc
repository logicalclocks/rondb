# ronsql_rdrs_disconnect.inc -- RONDB-1124 (ronsql_release_plan.md B2.6):
# a client that goes away cancels its /ronsql statement.  The caller set
# ERROR_INSERT 5171, which holds the merge of a join aggregation, and
# ST_QUERY is one; every statement asks for 10000 ms, so no deadline
# passes.  DC_MODE:
#   running  the client gives up after 1 s (curl --max-time 1).  Its
#            statement is cancelled and stops at its next wait (4044).
#   queued   a holding statement takes the one RonSQL worker, and a second
#            client gives up after 1 s while its statement waits in the
#            queue.  It is dropped when the worker is free.
#   idle     the client waits, and RDRS closes the idle connection after
#            REST.IdleConnectionTimeoutS = 6.  That cancels it too.
# The insert is cleared later (2.5 s, or 9 s for idle), so that the
# close of the cancelled query ends.  Then the next statement must run.
#
# Nothing is answered to a client that went away, and the RonSQL metrics
# count such a request as 4xx (499): the /metrics counters of /ronsql,
# read before and after, show one 4xx and no 5xx.  Without the cancel the
# statement would end with its result (a 2xx) once the merge is released.
--perl
use strict;
use warnings;
use POSIX qw(:sys_wait_h);
use Text::ParseWords qw(shellwords);
use Time::HiRes qw(time sleep);

my $tmp = $ENV{MYSQL_TMP_DIR};
my $mode = $ENV{DC_MODE};
my $base = "http://$ENV{RDRS_NOKEY_HOST}:$ENV{RDRS_NOKEY_PORT}";
my $body_file = "$tmp/dc_body.json";
my @mysql = shellwords($ENV{MYSQL});
my $scan_sql = "SELECT COALESCE(SUM(used), 0) FROM ndbinfo.ndb\$pools "
             . "WHERE pool_name = 'TC Scan Record'";

open(my $bf, '>', $body_file) or die "ronsql_rdrs_disconnect: $body_file: $!\n";
print $bf '{"query":"' . $ENV{ST_QUERY}
    . '","database":"test","outputFormat":"TEXT"}';
close($bf);

# The /ronsql request counters by status ("200", "400", "500", "other").
sub ronsql_counters {
  my %count = ('200' => 0, '400' => 0, '500' => 0, 'other' => 0);
  open(my $ph, '-|', 'curl', '-s', '--max-time', '30', "$base/metrics")
    or die "ronsql_rdrs_disconnect: curl /metrics: $!\n";
  while (my $line = <$ph>) {
    next unless $line =~ /^rdrs_endpoints_response_status_count\{([^}]*)\}\s+(\S+)/;
    my ($labels, $value) = ($1, $2);
    next unless $labels =~ /endpoint="ronsql"/;
    $count{$1} = $value + 0 if $labels =~ /status="([^"]+)"/;
  }
  close($ph);
  return %count;
}

sub start_curl {
  my ($max_time, $out_file, $hdr_file) = @_;
  my @cmd = ('curl', '-s', '--max-time', $max_time, '-o', $out_file,
             '-D', $hdr_file, '-X', 'POST',
             '-H', 'Content-Type: application/json',
             '-H', 'X-RonSQL-Timeout-Ms: 10000',
             "$base/0.1.0/ronsql", '--data-binary', "\@$body_file");
  my $pid = fork();
  die "ronsql_rdrs_disconnect: fork failed: $!\n" unless defined $pid;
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

sub http_status {
  my ($hdr_file) = @_;
  my $status = 'none';
  if (open(my $hf, '<', $hdr_file)) {
    while (my $line = <$hf>) {
      $status = $1 if $line =~ m{^HTTP/[0-9.]+ (\d+)};
    }
    close($hf);
  }
  return $status;
}

sub curl_outcome {
  my ($status) = @_;
  my $code = $status >> 8;
  return "the client gave up (curl exit code 28)" if $code == 28;
  # 52: an empty reply, 56: the connection reset; how the closed socket
  # reaches curl.
  return "the server closed the connection" if $code == 52 || $code == 56;
  return "curl exit code $code";
}

# Wait for pid until clear_at (seconds since start, from now on), clear
# the insert then, and return pid's status once both are done.
sub wait_and_clear {
  my ($pid, $start, $clear_after_s) = @_;
  my $status = -1;
  my $cleared = 0;
  my $deadline = $start + 120;
  while (time() < $deadline) {
    if ($status < 0 && waitpid($pid, WNOHANG) == $pid) {
      $status = $?;
    }
    if (!$cleared && time() - $start >= $clear_after_s) {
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
    $status = $?;
  }
  return $status;
}

my %before = ronsql_counters();

if ($mode eq 'running') {
  my $pid = start_curl('1', "$tmp/dc_out", "$tmp/dc_hdrs");
  my $status = wait_and_clear($pid, time(), 2.5);
  print curl_outcome($status) . "\n";
} elsif ($mode eq 'queued') {
  my $hold = start_curl('60', "$tmp/dc_hold_out", "$tmp/dc_hold_hdrs");
  my $busy_polls = 0;
  my $busy_deadline = time() + 60;
  while ($busy_polls < 5) {
    if (time() > $busy_deadline) {
      clear_insert();
      die "ronsql_rdrs_disconnect: the holding statement did not start\n";
    }
    $busy_polls = scan_records_in_use() > 0 ? $busy_polls + 1 : 0;
    sleep(0.05);
  }
  my $pid = start_curl('1', "$tmp/dc_out", "$tmp/dc_hdrs");
  my $status = wait_and_clear($pid, time(), 2.5);
  print curl_outcome($status) . "\n";
  waitpid($hold, 0);
  print "holding statement: http status " . http_status("$tmp/dc_hold_hdrs")
      . "\n";
  unlink("$tmp/dc_hold_out", "$tmp/dc_hold_hdrs");
} elsif ($mode eq 'idle') {
  my $pid = start_curl('60', "$tmp/dc_out", "$tmp/dc_hdrs");
  # drogon checks idle connections in 1 s ticks: closed at 6-7 s.
  my $status = wait_and_clear($pid, time(), 9.0);
  print curl_outcome($status) . "\n";
} else {
  die "ronsql_rdrs_disconnect: unknown DC_MODE $mode\n";
}
print "response to the client: " . http_status("$tmp/dc_hdrs") . "\n";
unlink("$tmp/dc_out", "$tmp/dc_hdrs");

# The next statement gets the worker.
my $next = start_curl('60', "$tmp/dc_next_out", "$tmp/dc_next_hdrs");
waitpid($next, 0);
print "next statement: http status " . http_status("$tmp/dc_next_hdrs") . "\n";
unlink("$tmp/dc_next_out", "$tmp/dc_next_hdrs");

# A request's metrics are recorded when it is destroyed, right after its
# answer.
sleep(0.5);
my %after = ronsql_counters();
printf "ronsql requests since: 4xx +%d, 5xx +%d\n",
    $after{'400'} - $before{'400'}, $after{'500'} - $before{'500'};
unlink($body_file);
EOF
