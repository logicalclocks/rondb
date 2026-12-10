# ronsql_null_row_batch_case.inc -- one case of ronsql_null_row_batch:
# a statement compared with mysqld (ronsql_check.inc), then the NULL rows
# of its aggregated table as DBSPJ counted them.
#
# Inputs, each reset at the end:
#   $nb_case        the case id, printed with the statistics
#   $nb_what        the case title
#   $QUERY          the statement: one line, ';' at the end, no quotes
#   $nb_prefix      a RonSQL statement-head hint (DYN_FIRST_MATCH = 0|1),
#                   sent to RDRS only ($RONSQL_PREFIX), or empty
#   $explain_greps  optional, as in ronsql_check.inc
#
# The test has turned the batch statistics on (DUMP 2651 1).  Each RonSQL
# run of the statement ends one DBSPJ request (the parent rows of the case
# are in one fragment), and the request prints one line for its
# aggregated table, the inner table, in the node log
# (Dbspj::scanFrag_printBatchStats): "NULL rows N in S signals" are the
# parent rows without a match that DBSPJ sent to DBLQH, in S
# JOIN_AGG_NULL_ROW_REQs.  ronsql_check.inc runs the statement through
# RDRS and, without a prefix, through ronsql_cli too: one line, or two
# lines that are the same.  mysqld does not push the aggregation
# (ndb_join_pushdown_aggregate is off) and prints none.  The lines of the
# case are printed sorted, "<case>: NULL rows N in S signals".
--let $_nb_runs = 2
--let $suppress_ronsql_cli =
if ($nb_prefix != '')
{
  --let $RONSQL_PREFIX = $nb_prefix
  --let $suppress_ronsql_cli = yes
  --let $_nb_runs = 1
}

--echo
--echo === $nb_case: $nb_what ===

# Where each data node log ends before the statement runs.
--perl
use strict;
use warnings;
use Time::HiRes qw(sleep);
my $vardir = $ENV{MYSQLTEST_VARDIR}
  or die "ronsql_null_row_batch_case.inc: MYSQLTEST_VARDIR is not set\n";
my @logs = sort glob("$vardir/mysql_cluster.1/ndbd.*/ndbd.log");
die "ronsql_null_row_batch_case.inc: no data node log in "
  . "$vardir/mysql_cluster.1\n" unless @logs;
# Let a line of an earlier statement reach its log first.
sleep(0.2);
my $file = "$ENV{MYSQL_TMP_DIR}/nb-log-offsets";
open(my $out, '>', $file)
  or die "ronsql_null_row_batch_case.inc: $file: $!\n";
for my $log (@logs) {
  my $size = -s $log;
  $size = 0 unless defined $size;
  print $out "$size $log\n";
}
close($out);
EOF

--source suite/ronsql/include/ronsql_check.inc

# The statistics lines the statement's RonSQL runs printed.  Wait up to
# 30 s for as many as there were runs, then a little longer for more.
# mysqltest variable names ignore case: NB_CASE would be $nb_case itself,
# and would reach the environment as nb_case.
--let NB_STAT_CASE = $nb_case
--let NB_STAT_RUNS = $_nb_runs
--perl
use strict;
use warnings;
use Time::HiRes qw(sleep time);
my $case = $ENV{NB_STAT_CASE};
my $runs = $ENV{NB_STAT_RUNS};
my $file = "$ENV{MYSQL_TMP_DIR}/nb-log-offsets";
open(my $in, '<', $file)
  or die "ronsql_null_row_batch_case.inc: $file: $!\n";
my @logs;
while (my $line = <$in>) {
  chomp($line);
  my ($offset, $log) = split(/ /, $line, 2);
  push @logs, [$log, $offset];
}
close($in);
unlink($file);

sub stats_lines {
  my @found;
  for my $entry (@logs) {
    my ($log, $offset) = @$entry;
    open(my $fh, '<', $log) or next;
    seek($fh, $offset, 0);
    while (my $line = <$fh>) {
      next unless $line =~ /SPJ batch stats .*\(aggregated table\).*NULL rows (\d+) in (\d+) signals/;
      push @found, "NULL rows $1 in $2 signals";
    }
    close($fh);
  }
  return sort @found;
}

my @found = stats_lines();
my $deadline = time() + 30;
while (@found < $runs && time() < $deadline) {
  sleep(0.2);
  @found = stats_lines();
}
sleep(0.3);
@found = stats_lines();
print "$case: no batch statistics line of the aggregated table\n"
  unless @found;
print "$case: $_\n" for @found;
EOF

--let $nb_case =
--let $nb_what =
--let $nb_prefix =
--let $suppress_ronsql_cli =
--let $_nb_runs =
