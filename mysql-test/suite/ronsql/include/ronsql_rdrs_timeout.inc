# ronsql_rdrs_timeout.inc -- RONDB-1124 (ronsql_release_plan.md B2.4):
# send ST_QUERY to /ronsql of the first rdrs instance ($RDRS_NOKEY_*),
# perhaps with an X-RonSQL-Timeout-Ms header, and print the answer.
#
#   ST_QUERY           the statement
#   ST_TIMEOUT_HEADER  the header's value, or "none" for no header
#   ST_CLEAR_AFTER_MS  0: the request runs as it is.  N > 0: the caller
#                      set ERROR_INSERT 5171, which holds the merge of a
#                      join aggregation; the request is sent in the
#                      background and the insert cleared N ms later.  The
#                      statement ends at its deadline (4043), but its close
#                      waits for the held merge, and RDRS answers only
#                      after the close until B2.5.
#
# Prints the HTTP status, the X-RonSQL-Error-Class and X-RonSQL-NDB-Error
# headers when present, and the body: for 200 all of it, otherwise the
# lines that name the error ("[<class>] ..." and "Join query failed: ...").
--perl
use strict;
use warnings;
use POSIX qw(:sys_wait_h);
use Time::HiRes qw(time sleep);

my $tmp = $ENV{MYSQL_TMP_DIR};
my $body_file = "$tmp/st_body.json";
my $out_file = "$tmp/st_out";
my $hdr_file = "$tmp/st_hdrs";
my $header = $ENV{ST_TIMEOUT_HEADER};
my $clear_after_ms = $ENV{ST_CLEAR_AFTER_MS};

open(my $bf, '>', $body_file) or die "ronsql_rdrs_timeout: $body_file: $!\n";
print $bf '{"query":"' . $ENV{ST_QUERY}
    . '","database":"test","outputFormat":"TEXT"}';
close($bf);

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
if ($clear_after_ms > 0) {
  sleep($clear_after_ms / 1000.0);
  system("$ENV{NDB_MGM} -e \"all error 0\" > /dev/null 2>&1");
}
waitpid($pid, 0);
print "curl failed with exit code " . ($? >> 8) . "\n" if $? != 0;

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
unlink($body_file, $out_file, $hdr_file);
EOF
