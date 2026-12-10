# star_offpath_probe.inc -- one probe of star_schema_chain_plan.md §4.1
# (RONDB-1124): an aggregating join with an index scan that is neither the
# aggregating table (the last one) nor above it.
#
# RonSQL accepts such a join when the aggregation reads no column of the
# scan, and DBSPJ does not join it as SQL does (read from the code on
# 2026-12-10):
#  - beside a lookup leaf the scan never runs.  DBSPJ plans the INNER
#    lookups of a scan query in one sequence, the leaf among them, and the
#    scan after that sequence; it starts the scan from rows that come back
#    to DBSPJ, and the leaf's rows go to the aggregation instead.  The
#    scan's filter and its rows per parent row are lost;
#  - beside a scan leaf, the leaf runs once for each parent row that the
#    scan matched (an INNER scan: the leaf waits for it) or in parallel
#    with it (LEFT), not once for each row of the scan.
#
# Each probe checks with EXPLAIN that the scan and the leaf are both below
# the root, then compares with mysqld (ronsql_check.inc).  While the fault
# is there the compare fails, and its diff shows RonSQL's groups beside
# mysqld's.  Guard G1 will refuse these statements (the probes become
# rejection pins); Phase 2(b) and 2(c) make sa-P3 and sa-P4 legal by
# moving the leaf below the scan (value compares again, with new EXPLAIN
# pins).  The expected results here are mysqld's.
#
# Input:
#   $offpath_title   the case line
#   $offpath_query   the statement, on one line, without quotes
#   $offpath_greps   strings that EXPLAIN of the statement must contain,
#                    one per line
#
# Data: the shared TPC-H-lite tables of the suite (cte_data.inc) and
# sa_evt of body_star_agg.inc, a row for each order with e_cust =
# o_custkey, e_day = o_orderkey MOD 7 and e_val = o_orderkey, and an
# ordered index on (e_cust, e_day).  Every customer has five orders and
# five sa_evt rows.

--source include/have_ndb.inc
--disable_warnings
call mtr.add_suppression("Schema dist coordinator detected timeout");
call mtr.add_suppression("Participant timeout");
--enable_warnings
--source suite/ronsql_cte/include/cte_schema.inc
--source suite/ronsql_cte/include/cte_data.inc

--disable_query_log
--disable_warnings
CREATE TABLE sa_evt (
  e_id   INT NOT NULL,
  e_cust INT NOT NULL,
  e_day  INT NOT NULL,
  e_val  INT NOT NULL,
  PRIMARY KEY USING HASH (e_id)
) ENGINE=NDB;
CREATE INDEX idx_sa_evt_cust_day ON sa_evt (e_cust, e_day);
INSERT INTO sa_evt
  SELECT o_orderkey, o_custkey, MOD(o_orderkey, 7), o_orderkey FROM orders;
--enable_warnings
--enable_query_log

--echo
--echo === $offpath_title ===
--let $QUERY = $offpath_query
--let $EXPLAIN_FILE = $MYSQL_TMP_DIR/star_offpath_explain.out
--source suite/ronsql/include/ronsql_explain.inc
--let OFFPATH_EXPLAIN_GREPS = $offpath_greps
--perl
use strict;
use warnings;
my $dir = $ENV{MYSQL_TMP_DIR};
open(my $in, '<', "$dir/star_offpath_explain.out")
  or die "star_offpath_probe.inc: star_offpath_explain.out: $!\n";
my $explain = do { local $/; <$in> };
close($in);
my @missing;
for my $pattern (split /\n/, $ENV{OFFPATH_EXPLAIN_GREPS}) {
  $pattern =~ s/^\s+|\s+$//g;
  next if $pattern eq '';
  push @missing, $pattern if index($explain, $pattern) < 0;
}
if (@missing) {
  print "EXPLAIN lacks: $_\n" for @missing;
  print "EXPLAIN:\n$explain";
  die "star_offpath_probe.inc: the scan is not where the probe needs it\n";
}
EOF
--remove_file $EXPLAIN_FILE

--let $QUERY = $offpath_query
--source suite/ronsql/include/ronsql_check.inc

--disable_query_log
--disable_warnings
DROP TABLE sa_evt;
--enable_warnings
--enable_query_log
--source suite/ronsql_cte/include/cte_drop.inc
