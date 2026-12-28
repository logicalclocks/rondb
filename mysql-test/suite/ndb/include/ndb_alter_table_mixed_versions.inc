# suite/ndb/include/ndb_alter_table_mixed_versions.inc
#
# The in-place ALTER TABLE and the CREATE TABLE statements of
# ndb_alter_table_mixed_versions, with a check after each one. Every statement
# is a schema transaction where the master DBDICT sends the parse request to
# the other node.
#
# USAGE
#
#   --let $phase= 1
#   --source suite/ndb/include/ndb_alter_table_mixed_versions.inc
#
# Phase N writes over the expired rows 16*N+1 to 16*N+16 of t1, adds the
# column cN to t1, adds 4 partitions to t2 and creates the tables parentN and
# childN. The phases must be run in order, from 1.

--let $last= `SELECT 16 * ($phase + 1)`
--let $first= `SELECT $last - 15`

--echo # A TTL of 7 days: the rows that are one day old are not expired
ALTER TABLE t1 ALGORITHM=INPLACE, COMMENT="NDB_TABLE=TTL=604800@ts";
eval $check_t1;
--echo # A TTL of 1 hour: they are expired again
ALTER TABLE t1 ALGORITHM=INPLACE, COMMENT="NDB_TABLE=TTL=3600@ts";
eval $check_t1;
--echo # TTL turned off
ALTER TABLE t1 ALGORITHM=INPLACE, COMMENT="NDB_TABLE=TTL=OFF";
eval $check_t1;
--echo # TTL turned on
ALTER TABLE t1 ALGORITHM=INPLACE, COMMENT="NDB_TABLE=TTL=3600@ts";
eval $check_t1;

--echo # Insert over 16 expired rows
eval INSERT INTO t1 (a, ts, v)
  WITH RECURSIVE seq(n) AS
    (SELECT $first UNION ALL SELECT n + 1 FROM seq WHERE n < $last)
  SELECT n, NOW(), $phase FROM seq;

--echo # An insert of each live row fails and changes nothing
--disable_query_log
--disable_result_log
--let $a= $last
while ($a)
{
  --error ER_DUP_ENTRY
  eval INSERT INTO t1 (a, ts, v) VALUES ($a, NOW(), 9);
  dec $a;
}
--enable_result_log
--enable_query_log
eval $check_t1;

--echo # Add a column
eval ALTER TABLE t1 ALGORITHM=INPLACE,
  ADD COLUMN c$phase INT NULL COLUMN_FORMAT DYNAMIC;
eval UPDATE t1 SET c$phase = a + $phase;
eval SELECT COUNT(v) AS n, SUM(c$phase = a + $phase) AS correct FROM t1;

--echo # Add partitions. This moves rows, live and expired ones
ALTER TABLE t2 ALGORITHM=INPLACE, ADD PARTITION PARTITIONS 4;
eval $check_t2;
eval $fragments_t2;
--echo # Count all rows of t2, also the expired ones
SET SESSION ttl_expired_rows_visible_in_delete = 1;
BEGIN;
DELETE FROM t2 WHERE v = a;
SELECT ROW_COUNT() AS n;
ROLLBACK;
SET SESSION ttl_expired_rows_visible_in_delete = DEFAULT;
eval $check_t2;
--echo # TTL turned off and on for t2
ALTER TABLE t2 ALGORITHM=INPLACE, COMMENT="NDB_TABLE=TTL=OFF";
eval $check_t2;
ALTER TABLE t2 ALGORITHM=INPLACE, COMMENT="NDB_TABLE=TTL=3600@ts";
eval $check_t2;

--echo # Create a table with a unique index, and one with a foreign key to it
eval CREATE TABLE parent$phase (
  a INT PRIMARY KEY,
  b INT NOT NULL,
  UNIQUE KEY uk (b)
) ENGINE=NDB;
eval CREATE TABLE child$phase (
  a INT PRIMARY KEY,
  p INT NOT NULL,
  KEY k (p),
  CONSTRAINT fk$phase FOREIGN KEY (p) REFERENCES parent$phase (a)
) ENGINE=NDB;
--echo # Parent rows 1-20, of which 1-10 have a child row
eval INSERT INTO parent$phase
  WITH RECURSIVE seq(n) AS
    (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 20)
  SELECT n, n + 100 FROM seq;
eval INSERT INTO child$phase SELECT a, a FROM parent$phase WHERE a <= 10;
--echo # The triggers of both indexes on b must see this update
eval UPDATE parent$phase SET b = b + 100;

# Also used by ndb_alter_table_mixed_versions_check.inc
let $check_ordered_index= SELECT COUNT(*) AS n, SUM(b = a + 200) AS correct
  FROM parent$phase FORCE INDEX (uk) WHERE b BETWEEN 1 AND 1000;
let $check_unique_index= SELECT a, b FROM parent$phase WHERE b = 205;
let $check_child= SELECT COUNT(*) AS n, SUM(p = a) AS correct
  FROM child$phase FORCE INDEX (k) WHERE p BETWEEN 1 AND 1000;

eval $check_ordered_index;
eval $check_unique_index;
eval SELECT a, b FROM parent$phase WHERE b = 105;
eval $check_child;
--echo # A duplicate in the unique index, a child row without a parent row and
--echo # a delete of a parent row that has a child row fail
--disable_result_log
--error ER_DUP_ENTRY
eval INSERT INTO parent$phase VALUES (21, 205);
--error ER_NO_REFERENCED_ROW_2
eval INSERT INTO child$phase VALUES (11, 21);
--error ER_ROW_IS_REFERENCED_2
eval DELETE FROM parent$phase WHERE a = 5;
--enable_result_log
eval $check_ordered_index;
eval $check_unique_index;
eval $check_child;
