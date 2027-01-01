# ==== Purpose ====
#
# Let the scan of ndb_reorg_hold_begin.inc go on and print what it has read.
# The reorg goes on with its delete pass when the scan has ended. The test
# has to reap the ALTER TABLE in server1.

--connection reorg_lock
--disable_result_log
SELECT RELEASE_LOCK('reorg_hold');
--enable_result_log

--echo # The scan that was open across the commit of the reorg
--connection reorg_scan
--reap

--disconnect reorg_lock
--disconnect reorg_scan
--connection server2
