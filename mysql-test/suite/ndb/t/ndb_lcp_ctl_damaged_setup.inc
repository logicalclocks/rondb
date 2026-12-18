# Creates table $t with 600 rows: 500 in a completed local checkpoint, then
# 100 in the REDO log only. With $no_lcp set, no checkpoint is taken, so
# DIH knows none for the fragment. Sets $tid, $rows and, after a checkpoint,
# $lcp_id, $usable and $free (the slot of the usable copy and the other one).
--disable_query_log
--eval CREATE TABLE $t (a INT PRIMARY KEY, b VARCHAR(64)) ENGINE=ndbcluster
--eval INSERT INTO $t WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 500) SELECT n, REPEAT('x', 40) FROM s
--let $tid= `SELECT id FROM ndbinfo.dict_obj_info WHERE fq_name = 'test/def/$t'`
if (!$no_lcp)
{
  --exec $NDB_MGM -e "all dump 7099" >> $NDB_TOOLS_OUTPUT
  --exec $CTL wait_lcp $FS $tid 0 0
}
--eval INSERT INTO $t WITH RECURSIVE s(n) AS (SELECT 501 UNION ALL SELECT n + 1 FROM s WHERE n < 600) SELECT n, REPEAT('y', 40) FROM s
--let $rows= 600
--enable_query_log
# The REDO rows are in a completed global checkpoint before the stop.
--sleep 4
if (!$no_lcp)
{
  --exec $CTL lcpid_inc $FS $tid 0 > $MYSQLTEST_VARDIR/tmp/ndb_lcp_ctl.inc
  --source $MYSQLTEST_VARDIR/tmp/ndb_lcp_ctl.inc
  --remove_file $MYSQLTEST_VARDIR/tmp/ndb_lcp_ctl.inc
}
