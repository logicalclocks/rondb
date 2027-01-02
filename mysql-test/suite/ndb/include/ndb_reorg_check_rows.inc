# ==== Purpose ====
#
# Check a table of ndb_reorg_create_table.inc when no reorg is running:
# every row is there once, is found by its key, and DBDIH counts no scan. A
# scan that stays counted makes the next reorg of the table wait for ever.
#
# ==== Usage ====
#
# --let $reorg_table = NAME
# --source suite/ndb/include/ndb_reorg_check_rows.inc

--echo # $reorg_table: table scan, ordered index scan, primary key lookups
--exec $NDB_SELECT_ALL -d test --nodata --skip-header $reorg_table
--exec $NDB_SELECT_ALL -d test --nodata --skip-header --order $reorg_table kb

--connection server1
eval SELECT COUNT(*) AS rows_by_key
  FROM test.reorg_keys STRAIGHT_JOIN test.$reorg_table FORCE INDEX (PRIMARY)
  ON $reorg_table.a = reorg_keys.k;

--connection server2
--let $_id = `SELECT id FROM ndbinfo.dict_obj_info WHERE fq_name = 'test/def/$reorg_table'`
--let $wait_condition = SELECT SUM(current_scan_count + scan_count_wait + is_reorg_ongoing) = 0 FROM test.reorg_status WHERE table_id = $_id
--source include/wait_condition.inc
--echo # $reorg_table: checked the scan counters
--connection server1
