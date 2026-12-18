# Creates table $t with 600 rows: 500 in a completed local checkpoint, then
# 100 in the REDO log only. With $no_lcp set, no checkpoint is taken, so
# DIH knows none for the fragment. Sets $tid and $rows.
--disable_query_log
--source ndb_lcp_ctl_damaged_quiet.inc
# TimeBetweenLocalCheckpoints does not hold checkpoints off: LQH forces one
# once a third of the REDO log is in use (Dblqh::force_lcp). The stall holds
# every checkpoint start until dump 7027 0 or the node's next start.
--exec $NDB_MGM -e "all dump 7027 91919191" >> $NDB_TOOLS_OUTPUT
--eval CREATE TABLE $t (a INT PRIMARY KEY, b VARCHAR(64)) ENGINE=ndbcluster
--eval INSERT INTO $t WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 500) SELECT n, REPEAT('x', 40) FROM s
--let $tid= `SELECT id FROM ndbinfo.dict_obj_info WHERE fq_name = 'test/def/$t'`
# The new table takes the id of a table dropped before it, and Backup removes
# a dropped table's files in the background: wait until they are gone, so
# every file of $tid read below is this table's own.
--exec $CTL wait_none $FS $tid 0
if (!$no_lcp)
{
  --exec $NDB_MGM -e "all dump 7027 0" >> $NDB_TOOLS_OUTPUT
  --exec $NDB_MGM -e "all dump 7099" >> $NDB_TOOLS_OUTPUT
  --exec $CTL wait_lcp $FS $tid 0 0
  --source ndb_lcp_ctl_damaged_quiet.inc
}
--eval INSERT INTO $t WITH RECURSIVE s(n) AS (SELECT 501 UNION ALL SELECT n + 1 FROM s WHERE n < 600) SELECT n, REPEAT('y', 40) FROM s
--let $rows= 600
--enable_query_log
# The REDO rows are in a completed global checkpoint before the stop.
--sleep 4
