# RONDB-1158: a USER ALIAS dropped while a transaction tagged with it is
# open, and its freed id taken by the next USER created. The transaction
# runs on the USER its alias resolved to when it started, so the drop
# completes at once. Before, DBTC kept the alias id and version and
# looked them up again at every later request: the reused id stopped a
# debug data node on the version check.
#
# The test dies unless the drop finishes while the transaction is open and
# the new USER takes the alias's id, so it cannot pass without the reuse.
# The drop runs in the background, so that a drop that waits for the
# transaction fails the test here instead of hanging it.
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

connect (lena, 127.0.0.1, lena, pw, lifetime, $MASTER_MYPORT);

--echo # A transaction tagged with the alias lena reads by primary key.
connection lena;
BEGIN;
SELECT c FROM lifetime.t WHERE a = 1;

--echo # The alias is dropped while the transaction is open, and a new USER
--echo # takes its id.
connection default;
--exec_in_background $NDB_MGM -e "USER ALIAS DROP lena" > $MYSQLTEST_VARDIR/tmp/alias_drop.txt 2>&1
let ALIAS_DROP_WAIT = 10;
--source suite/ndb_quota/include/alias_drop_wait.inc
if (!$drop_done)
{
  --die USER ALIAS DROP lena did not finish while the transaction was open
}
--error 255,65280
--exec $NDB_MGM -e "USER ALIAS GET lena"
--disable_result_log
--exec $NDB_MGM -e "USER SET lena_filler --rate-per-sec=1000"
--exec $NDB_MGM -e "USER GET lena_filler" > $MYSQLTEST_VARDIR/tmp/lena_filler.txt
--enable_result_log
--perl
use strict;
my $tmp = "$ENV{MYSQLTEST_VARDIR}/tmp";
sub field {
  my ($file, $name) = @_;
  open(my $f, '<', "$tmp/$file") or die "$file: $!";
  while (<$f>) { return $1 if /^\s*$name = (\d+)/; }
  die "no $name in $file";
}
my $alias_id = field('lena_alias.txt', 'aliasId');
my $filler_id = field('lena_filler.txt', 'userId');
die "USER lena_filler took id $filler_id, not the dropped alias's id " .
    "$alias_id\n" if $filler_id != $alias_id;
print "lena_filler takes the alias lena's id\n";
EOF

--echo # The open transaction reads again and commits.
connection lena;
eval $second_read;
COMMIT;

--echo # Cleanup
connection default;
disconnect lena;
--disable_result_log
--exec $NDB_MGM -e "USER DROP lena_filler"
--exec $NDB_MGM -e "USER DROP lena_rl"
--enable_result_log
--remove_files_wildcard $MYSQLTEST_VARDIR/tmp alias_drop*
--remove_files_wildcard $MYSQLTEST_VARDIR/tmp lena_*.txt
DROP USER 'lena'@'%';
DROP DATABASE lifetime;
