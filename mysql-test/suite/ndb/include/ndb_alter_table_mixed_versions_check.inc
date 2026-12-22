# suite/ndb/include/ndb_alter_table_mixed_versions_check.inc
#
# Check all rows of the three tables of ndb_alter_table_mixed_versions, and
# the column that was added last, c$phase.
#
# USAGE
#
#   --let $phase= 1
#   --source suite/ndb/include/ndb_alter_table_mixed_versions_check.inc

eval $check_t1;
eval SELECT COUNT(v) AS n, SUM(c$phase = a + $phase) AS correct FROM t1;
eval $check_t2;
--echo # Count all rows of t2, also the expired ones
SET SESSION ttl_expired_rows_visible_in_delete = 1;
BEGIN;
DELETE FROM t2 WHERE v = a;
SELECT ROW_COUNT() AS n;
ROLLBACK;
SET SESSION ttl_expired_rows_visible_in_delete = DEFAULT;
--echo # All columns of all rows of t3
--disable_query_log
eval $check_t3;
--enable_query_log
