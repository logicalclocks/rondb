# Set a quota on a database in the replica cluster, use more than the quota
# allows by writing in the source cluster, and check that the replica cluster
# applies all changes but rejects its own writes.
#
# let $quota_db=      name of the database, it is created and dropped here
# let $quota_option=  quota to set in the replica cluster
# let $row_size=      number of bytes in column b
# let $check_delete=  1 if deletes are rejected as well
# --source suite/ndb_rpl/t/ndb_rpl_database_quota.inc

--source include/rpl/connection_source.inc
eval CREATE DATABASE $quota_db;
# Writes of the unique index and of the blob parts are not sent by the applier
# as writes to t1, the quota must not stop them either.
eval CREATE TABLE $quota_db.t1 (a INT PRIMARY KEY, b VARCHAR(20000), c INT, d TEXT, UNIQUE KEY (c)) ENGINE=NDB CHARACTER SET latin1;
# The applier must scan to find rows in tables without a primary key, the whole
# table in t2 and an index in t3.
eval CREATE TABLE $quota_db.t2 (a INT, b VARCHAR(100)) ENGINE=NDB;
eval CREATE TABLE $quota_db.t3 (a INT, b VARCHAR(100), KEY (a)) ENGINE=NDB;
# Deletes in t4 make the data nodes scan an index of t5.
eval CREATE TABLE $quota_db.t4 (a INT PRIMARY KEY) ENGINE=NDB;
eval CREATE TABLE $quota_db.t5 (a INT PRIMARY KEY, b INT, FOREIGN KEY (b) REFERENCES $quota_db.t4 (a) ON DELETE CASCADE) ENGINE=NDB;
--source include/rpl/sync_to_replica.inc
--exec $NDB_MGM --ndb-connectstring="$NDB_CONNECTSTRING_SLAVE" -e "DATABASE QUOTA SET $quota_db $quota_option"

--echo # Use more than the quota of the replica cluster.
--source include/rpl/connection_source.inc
let $i = 3;
while ($i)
{
  eval INSERT INTO $quota_db.t1 WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 50) SELECT n + 50 * ($i - 1), REPEAT('b', $row_size), n + 50 * ($i - 1), REPEAT('d', 5000) FROM seq;
  dec $i;
}
eval INSERT INTO $quota_db.t2 WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 20) SELECT n, 'k' FROM seq;
eval INSERT INTO $quota_db.t3 WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 20) SELECT n, 'k' FROM seq;
eval INSERT INTO $quota_db.t4 WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 20) SELECT n FROM seq;
eval INSERT INTO $quota_db.t5 WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 20) SELECT n, n FROM seq;
--source include/rpl/sync_to_replica.inc

--echo # The replica cluster rejects its own writes.
# With a rate limit the error can be 243 or 2203, since a statement can already
# be rejected when it scans for table statistics while it opens the table.
--replace_regex /(243|2203) '(Write|Read) Rate/243 or 2203 'Rate/
--error 1297
eval INSERT INTO $quota_db.t1 VALUES (5000, 'x', 5000, 'x');
--replace_regex /(243|2203) '(Write|Read) Rate/243 or 2203 'Rate/
--error 1297
eval UPDATE $quota_db.t1 SET b = 'x' WHERE a = 1;
if ($check_delete)
{
  --replace_regex /(243|2203) '(Write|Read) Rate/243 or 2203 'Rate/
  --error 1297
  eval DELETE FROM $quota_db.t1 WHERE a = 1;
}

--echo # The applier must be able to open tables while the quota is exceeded.
# Opening a table scans it for statistics. Without this the applier would use
# the tables that it opened before the quota was exceeded.
FLUSH TABLES;

--echo # The quota is exceeded, all kinds of changes must still be applied.
--source include/rpl/connection_source.inc
eval INSERT INTO $quota_db.t1 WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 50) SELECT n + 1000, REPEAT('e', $row_size), n + 1000, REPEAT('f', 5000) FROM seq;
eval UPDATE $quota_db.t1 SET b = REPEAT('g', $row_size), c = c + 10000 WHERE a <= 20;
eval UPDATE $quota_db.t1 SET d = REPEAT('h', 9000) WHERE a > 20 AND a <= 40;
eval DELETE FROM $quota_db.t1 WHERE a > 140 AND a <= 150;
BEGIN;
eval INSERT INTO $quota_db.t1 VALUES (2000, REPEAT('i', $row_size), 2000, REPEAT('j', 5000));
eval UPDATE $quota_db.t1 SET c = 2001 WHERE a = 2000;
eval DELETE FROM $quota_db.t1 WHERE a = 50;
COMMIT;
eval UPDATE $quota_db.t2 SET b = 'l' WHERE a <= 10;
eval DELETE FROM $quota_db.t2 WHERE a > 15;
eval UPDATE $quota_db.t3 SET b = 'l' WHERE a <= 10;
eval DELETE FROM $quota_db.t3 WHERE a > 15;
eval DELETE FROM $quota_db.t4 WHERE a <= 5;
# Must not start with a digit, only the number would be compared below.
let $contents = SELECT CONCAT('t1: ', (SELECT CONCAT(SUM(CRC32(CONCAT_WS(',', a, b, c, d))), ' ', COUNT(*)) FROM $quota_db.t1), ', ', 't2: ', (SELECT CONCAT(SUM(CRC32(CONCAT_WS(',', a, b))), ' ', COUNT(*)) FROM $quota_db.t2), ', ', 't3: ', (SELECT CONCAT(SUM(CRC32(CONCAT_WS(',', a, b))), ' ', COUNT(*)) FROM $quota_db.t3), ', ', 't4: ', (SELECT CONCAT(SUM(CRC32(CONCAT_WS(',', a))), ' ', COUNT(*)) FROM $quota_db.t4), ', ', 't5: ', (SELECT CONCAT(SUM(CRC32(CONCAT_WS(',', a, b))), ' ', COUNT(*)) FROM $quota_db.t5));
let $source_contents = `$contents`;
--source include/rpl/sync_to_replica.inc

--echo # The quota is still exceeded.
--replace_regex /(243|2203) '(Write|Read) Rate/243 or 2203 'Rate/
--error 1297
eval INSERT INTO $quota_db.t1 VALUES (5000, 'x', 5000, 'x');

--echo # Compare the tables without the quota, a rate limit rejects reads too.
--exec $NDB_MGM --ndb-connectstring="$NDB_CONNECTSTRING_SLAVE" -e "DATABASE QUOTA DROP $quota_db"
let $replica_contents = `$contents`;
if ($replica_contents != $source_contents)
{
  --echo Source:  $source_contents
  --echo Replica: $replica_contents
  --die The replica cluster has not applied all changes
}
eval SELECT (SELECT COUNT(*) FROM $quota_db.t1) AS t1, (SELECT COUNT(*) FROM $quota_db.t2) AS t2, (SELECT COUNT(*) FROM $quota_db.t3) AS t3, (SELECT COUNT(*) FROM $quota_db.t4) AS t4, (SELECT COUNT(*) FROM $quota_db.t5) AS t5;

--source include/rpl/connection_source.inc
eval DROP TABLE $quota_db.t5;
eval DROP DATABASE $quota_db;
--source include/rpl/sync_to_replica.inc
