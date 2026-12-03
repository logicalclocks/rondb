# RONDB-1158: a USER ALIAS dropped while a transaction tagged with it is
# open, and its freed id taken by the next USER created. The transaction
# runs on the USER its alias resolved to when it started, so the drop
# does not wait for it. Before, DBTC kept the alias id and version and
# looked them up again at every later request: the reused id stopped a
# debug data node on the version check.
#
# Whatever the fix, the transaction's later read must succeed, the data
# node must stay up and the drop must have completed by the end. The drop
# runs in the background: a drop that waits for the open transaction then
# finishes after COMMIT. A USER is created to take the freed id only when
# the drop has finished while the transaction is open; the ids are written
# to $MYSQLTEST_VARDIR/tmp/alias_lifetime.ids (kept under log/<test>/tmp
# when the test fails), since the result must not depend on whether the
# drop waited.
#
# Set before sourcing:
#   $second_read  the read the open transaction runs after the drop

CREATE DATABASE lifetime;
CREATE TABLE lifetime.t (a INT PRIMARY KEY, b INT NOT NULL, c INT NOT NULL,
                         UNIQUE KEY ub (b))
  ENGINE ndb;
INSERT INTO lifetime.t VALUES (1,1,1),(2,2,2),(3,3,3);
CREATE USER 'lena'@'%' IDENTIFIED BY 'pw';
GRANT ALL PRIVILEGES ON lifetime.* TO 'lena'@'%';

--disable_result_log
--exec $NDB_MGM -e "USER SET lena_rl --rate-per-sec=1000"
--exec $NDB_MGM -e "USER ALIAS SET lena --target=lena_rl"
--exec $NDB_MGM -e "USER ALIAS GET lena" > $MYSQLTEST_VARDIR/tmp/lena_alias.txt
--enable_result_log
--remove_files_wildcard $MYSQLTEST_VARDIR/tmp alias_drop*
--remove_files_wildcard $MYSQLTEST_VARDIR/tmp lena_filler.txt

connect (lena, 127.0.0.1, lena, pw, lifetime, $MASTER_MYPORT);

--echo # A transaction tagged with the alias lena reads by primary key.
connection lena;
BEGIN;
SELECT c FROM lifetime.t WHERE a = 1;

--echo # The alias is dropped while the transaction is open.
connection default;
--exec_in_background $NDB_MGM -e "USER ALIAS DROP lena" > $MYSQLTEST_VARDIR/tmp/alias_drop.txt 2>&1
let ALIAS_DROP_WAIT = 10;
--source suite/ndb_quota/include/alias_drop_wait.inc
if ($drop_done)
{
  --disable_result_log
  --exec $NDB_MGM -e "USER SET lena_filler --rate-per-sec=1000"
  --exec $NDB_MGM -e "USER GET lena_filler" > $MYSQLTEST_VARDIR/tmp/lena_filler.txt
  --enable_result_log
}
--perl
use strict;
my $tmp = "$ENV{MYSQLTEST_VARDIR}/tmp";
my $log = "$tmp/alias_lifetime.ids";
sub field {
  my ($file, $name) = @_;
  open(my $f, '<', "$tmp/$file") or return undef;
  while (<$f>) { return $1 if /^\s*$name = (\d+)/; }
  return undef;
}
my $alias_id = field('lena_alias.txt', 'aliasId');
my $filler_id = field('lena_filler.txt', 'userId');
my $filler_version = field('lena_filler.txt', 'userVersion');
open(my $out, '>', $log) or die "$log: $!";
print $out "waited up to $ENV{ALIAS_DROP_WAIT} s for the drop\n";
print $out "alias lena aliasId = $alias_id\n";
if (defined($filler_id)) {
  print $out "USER lena_filler userId = $filler_id userVersion = " .
             "$filler_version\n";
  print $out ($filler_id == $alias_id
              ? "the freed alias id is reused\n"
              : "the freed alias id is NOT reused\n");
} else {
  print $out "the drop had not finished, no USER created\n";
}
close($out);
EOF

--echo # The open transaction reads again and commits.
connection lena;
eval $second_read;
COMMIT;

--echo # The drop has completed.
connection default;
let ALIAS_DROP_WAIT = 60;
--source suite/ndb_quota/include/alias_drop_wait.inc
if (!$drop_done)
{
  --die USER ALIAS DROP lena did not finish after the transaction committed
}
--error 255,65280
--exec $NDB_MGM -e "USER ALIAS GET lena"

--echo # Cleanup
disconnect lena;
--disable_result_log
--error 0,255,65280
--exec $NDB_MGM -e "USER DROP lena_filler"
--exec $NDB_MGM -e "USER DROP lena_rl"
--enable_result_log
--remove_files_wildcard $MYSQLTEST_VARDIR/tmp alias_drop*
--remove_files_wildcard $MYSQLTEST_VARDIR/tmp lena_*.txt
--remove_file $MYSQLTEST_VARDIR/tmp/alias_lifetime.ids
DROP USER 'lena'@'%';
DROP DATABASE lifetime;
