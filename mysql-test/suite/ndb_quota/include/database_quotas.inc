# Checks that the four quotas of a database refuse the transactions of the
# account $acct (password pw): max transaction size in $size_db, max
# parallel transactions in $par_db, memory in $mem_db and disk in $disk_db,
# each a database of its own with $rate_opt added to its quota. A DATABASE
# QUOTA DROP of $par_db waits for a transaction counted on it. The disk
# tables take three extents of the tablespace dq_ts. Leaves the databases
# and the quotas except $par_db's, which the drop removes.

--exec $NDB_MGM -e "DATABASE QUOTA SET $size_db --max-transaction-size=4 $rate_opt" >> $NDB_TOOLS_OUTPUT
--exec $NDB_MGM -e "DATABASE QUOTA SET $par_db --max-parallel-transactions=2 $rate_opt" >> $NDB_TOOLS_OUTPUT
--exec $NDB_MGM -e "DATABASE QUOTA SET $mem_db --in-memory-size=2 $rate_opt" >> $NDB_TOOLS_OUTPUT
--exec $NDB_MGM -e "DATABASE QUOTA SET $disk_db --on-disk-size=1 $rate_opt" >> $NDB_TOOLS_OUTPUT
eval CREATE DATABASE $size_db;
eval CREATE DATABASE $par_db;
eval CREATE DATABASE $mem_db;
eval CREATE DATABASE $disk_db;
eval CREATE TABLE $size_db.t1 (a INT PRIMARY KEY, b INT) ENGINE ndb;
eval CREATE TABLE $par_db.t1 (a INT PRIMARY KEY, b INT) ENGINE ndb;
eval CREATE TABLE $mem_db.t1 (a INT PRIMARY KEY, b VARCHAR(20000)) ENGINE ndb
  CHARACTER SET latin1;
eval CREATE TABLE $disk_db.t1 (a INT PRIMARY KEY, b INT STORAGE DISK)
  TABLESPACE dq_ts ENGINE ndb
  COMMENT="NDB_TABLE=PARTITION_BALANCE=FOR_RA_BY_NODE";
eval CREATE TABLE $disk_db.t2 LIKE $disk_db.t1;
eval CREATE TABLE $disk_db.t3 LIKE $disk_db.t1;
eval GRANT ALL PRIVILEGES ON $size_db.* TO '$acct'@'%';
eval GRANT ALL PRIVILEGES ON $par_db.* TO '$acct'@'%';
eval GRANT ALL PRIVILEGES ON $mem_db.* TO '$acct'@'%';
eval GRANT ALL PRIVILEGES ON $disk_db.* TO '$acct'@'%';
connect (q1, 127.0.0.1, $acct, pw, $size_db, $MASTER_MYPORT);
connect (q2, 127.0.0.1, $acct, pw, $par_db, $MASTER_MYPORT);
connect (q3, 127.0.0.1, $acct, pw, $par_db, $MASTER_MYPORT);

--echo # Max transaction size 4: four rows pass, five are refused.
connection q1;
eval INSERT INTO $size_db.t1 VALUES (1,0),(2,0),(3,0),(4,0);
--error 1297
eval INSERT INTO $size_db.t1 VALUES (5,0),(6,0),(7,0),(8,0),(9,0);
SHOW WARNINGS;

--echo # Max parallel transactions 2: a third is refused until one commits.
connection q1;
BEGIN;
eval INSERT INTO $par_db.t1 VALUES (1,0);
connection q2;
BEGIN;
eval INSERT INTO $par_db.t1 VALUES (2,0);
connection q3;
BEGIN;
--error 1297
eval INSERT INTO $par_db.t1 VALUES (3,0);
SHOW WARNINGS;
ROLLBACK;
connection q1;
COMMIT;
connection q2;
COMMIT;
connection q3;
eval INSERT INTO $par_db.t1 VALUES (3,0);

--echo # A drop of the quota waits for the transaction counted on it.
connection q1;
BEGIN;
eval INSERT INTO $par_db.t1 VALUES (4,0);
connection default;
--remove_files_wildcard $MYSQLTEST_VARDIR/tmp alias_drop*
--exec_in_background $NDB_MGM -e "DATABASE QUOTA DROP $par_db" > $MYSQLTEST_VARDIR/tmp/alias_drop.txt 2>&1
let DROP_WAIT_COMMAND = DATABASE QUOTA DROP;
let ALIAS_DROP_WAIT = 3;
--source suite/ndb_quota/include/alias_drop_wait.inc
if ($drop_done)
{
  --die DATABASE QUOTA DROP $par_db finished while a transaction counted on it was open
}
connection q1;
COMMIT;
connection default;
let ALIAS_DROP_WAIT = 60;
--source suite/ndb_quota/include/alias_drop_wait.inc
if (!$drop_done)
{
  --die DATABASE QUOTA DROP $par_db did not finish after the transaction committed
}
--remove_files_wildcard $MYSQLTEST_VARDIR/tmp alias_drop*
--error 255,65280
--exec $NDB_MGM -e "DATABASE QUOTA GET $par_db" >> $NDB_TOOLS_OUTPUT

--echo # Memory 2 MB: rows of 19000 bytes until one is refused.
connection q1;
--disable_query_log
let $i = 0;
let $refused = 0;
while (!$refused)
{
  inc $i;
  if ($i > 1000)
  {
    --die The memory quota of $mem_db refused no insert
  }
  --error 0,1297
  eval INSERT INTO $mem_db.t1 VALUES ($i, REPEAT('a', 19000));
  let $refused = $mysql_errno;
}
--enable_query_log
SHOW WARNINGS;
--error 1297
eval INSERT INTO $mem_db.t1 VALUES (0, REPEAT('a', 19000));

--echo # Disk 1 GB: three extents of 400 MB are 117% of it, so a write to a
--echo # disk table is refused once the usage is reported.
eval INSERT INTO $disk_db.t1 VALUES (1,0);
eval INSERT INTO $disk_db.t2 VALUES (1,0);
eval INSERT INTO $disk_db.t3 VALUES (1,0);
--disable_query_log
let $i = 1;
let $refused = 0;
while (!$refused)
{
  inc $i;
  if ($i > 100)
  {
    --die The disk quota of $disk_db refused no insert
  }
  --error 0,1297
  eval INSERT INTO $disk_db.t1 VALUES ($i, 0);
  let $refused = $mysql_errno;
  if (!$refused)
  {
    --sleep 0.1
  }
}
--enable_query_log
SHOW WARNINGS;

connection default;
disconnect q1;
disconnect q2;
disconnect q3;
