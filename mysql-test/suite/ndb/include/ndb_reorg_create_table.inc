# ==== Purpose ====
#
# Create an NDB table with 8000 rows and an ordered index for a reorg test.
# A fragment holds far more than one scan batch, so a scan that has
# delivered its first row still has rows to fetch in the data nodes.
#
# ==== Usage ====
#
# --let $reorg_table = NAME
# --source suite/ndb/include/ndb_reorg_create_table.inc

--connection server1
eval CREATE TABLE test.$reorg_table (
  a INT NOT NULL PRIMARY KEY,
  b INT NOT NULL,
  pad VARCHAR(200) NOT NULL,
  KEY kb (b)
) ENGINE=NDB;

--let $_batch = 0
while ($_batch < 8)
{
  eval INSERT INTO test.$reorg_table
    SELECT k, k, REPEAT('x', 200) FROM test.reorg_keys
    WHERE k > 1000 * $_batch AND k <= 1000 * ($_batch + 1);
  --inc $_batch
}
--echo # Created $reorg_table with 8000 rows
