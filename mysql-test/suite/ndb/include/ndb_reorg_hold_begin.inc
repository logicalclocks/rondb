# ==== Purpose ====
#
# Start a reorg of a table and hold it between its commit and its delete
# pass, for as long as the test wants.
#
# In that time the table uses its new distribution, and every moved row
# exists twice: in its new fragment, and in its old one, marked as moved.
#
# How: a reorg waits, after its commit, for the scans of the table that
# were open at the commit. Only then it deletes the old copies. So a scan
# is opened in server2 that stops at its first row, in GET_LOCK() on a lock
# held by another connection. No sleep decides on what the test sees.
#
# ==== Usage ====
#
# --let $reorg_table = NAME
# [--let $reorg_hold_index = NAME]
# --source suite/ndb/include/ndb_reorg_hold_begin.inc
# ... the reorg is held here, current connection is server2 ...
# --source suite/ndb/include/ndb_reorg_hold_end.inc
# --connection server1
# --reap
#
# Parameters:
#
#   $reorg_hold_index
#     Hold the reorg with a scan of this ordered index. Without it a table
#     scan is used. A reorg has always waited for table scans, so that
#     variant holds it also in a version where it does not wait for index
#     scans.
#
# Sets $reorg_table_id.

--connection server2
--let $reorg_table_id = `SELECT id FROM ndbinfo.dict_obj_info WHERE fq_name = 'test/def/$reorg_table'`

--connect (reorg_lock,127.0.0.1,root,,test,$MASTER_MYPORT1,)
--disable_result_log
SELECT GET_LOCK('reorg_hold', 10);
--enable_result_log

--let $_scan = $reorg_table USE INDEX ()
if ($reorg_hold_index)
{
  --let $_scan = $reorg_table FORCE INDEX ($reorg_hold_index) WHERE b >= 0
}

# The timeout depends on the row, so that GET_LOCK() is not evaluated before
# the scan is open. Each row takes the lock once more in the same session,
# which does not wait.
--connect (reorg_scan,127.0.0.1,root,,test,$MASTER_MYPORT1,)
--send_eval SELECT COUNT(*) AS rows_seen, SUM(LENGTH(pad)) AS bytes_seen, SUM(GET_LOCK('reorg_hold', 600 + MOD(a, 2))) AS locks_taken FROM $_scan

--connection server2
--let $wait_timeout = 60
--let $wait_condition = SELECT COUNT(*) = 1 FROM information_schema.processlist WHERE state = 'User lock'
--source include/wait_condition.inc

--connection server1
--send_eval ALTER TABLE test.$reorg_table ALGORITHM=INPLACE, REORGANIZE PARTITION

--connection server2
--let $wait_timeout = 60
--let $wait_condition = SELECT COUNT(*) = 4 FROM test.reorg_status WHERE table_id = $reorg_table_id AND is_reorg_ongoing = 1
--source include/wait_condition.inc
--echo # The reorg of $reorg_table has committed and waits for the open scan
--let $reorg_hold_index =
