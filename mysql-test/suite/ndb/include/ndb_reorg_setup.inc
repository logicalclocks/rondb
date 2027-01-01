# ==== Purpose ====
#
# Common start of the tests of an online table reorg
# (ALTER TABLE ... ALGORITHM=INPLACE, REORGANIZE PARTITION).
#
# Requires a config based on suite/ndb/t/ndb_addnode.cnf: four data nodes,
# nodes 3 and 4 without node group, and two MySQL servers. The query log is
# off after this include, the tests print what they check with --echo.
#
# The MySQL servers have different roles:
#
#   server1  runs the ALTER TABLE. It holds an exclusive metadata lock on
#            the table until the reorg has ended, so nothing else can use
#            the table there.
#   server2  has the scan that is open during the reorg, and reads ndbinfo.
#            It cannot open the table again between the commit of the reorg
#            and the end of the ALTER TABLE, since the version in its data
#            dictionary is the old one. Rows are counted with
#            ndb_select_all in that time.

--source include/not_windows.inc
--source include/not_parallel.inc
--source include/have_multi_ndb.inc

--disable_query_log

# CREATE NODEGROUP changes the cluster for the tests that follow
--source include/force_restart.inc

--connection server2
# One row per table and data node with the scan counters of DBDIH. The view
# saves the tests from escaping the dollar sign of the ndbinfo table.
CREATE VIEW test.reorg_status AS
  SELECT * FROM ndbinfo.ndb$table_distribution_status_all;

--connection server1
CREATE TABLE test.reorg_keys (k INT NOT NULL PRIMARY KEY) ENGINE=InnoDB;
--let $_batch = 0
while ($_batch < 8)
{
  eval INSERT INTO test.reorg_keys
    WITH RECURSIVE s (n) AS
      (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 1000)
    SELECT 1000 * $_batch + n FROM s;
  --inc $_batch
}
