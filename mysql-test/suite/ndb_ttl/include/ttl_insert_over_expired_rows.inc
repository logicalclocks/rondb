# suite/ndb_ttl/include/ttl_insert_over_expired_rows.inc
#
# Insert 16 rows that set every column (a=7, b='old', c=8), wait until they
# are expired, and insert the same 16 keys again naming only the key and the
# TTL column. The second insert of a key gives it a ttl_col an hour ahead.
# Nothing is written to the result file.
#
# The table has the columns (id, ttl_col, a, b, c) and a TTL of a few
# seconds. There is no purger in MTR, so the expired rows are still in the
# data nodes when the second insert arrives.
#
# USAGE
#
#   --let $ioe_table = test.t1
#   --let $ioe_first_id = 101
#   --source suite/ndb_ttl/include/ttl_insert_over_expired_rows.inc

--disable_query_log

--let $ioe_id = $ioe_first_id
--let $ioe_n = 16
while ($ioe_n)
{
  eval INSERT INTO $ioe_table VALUES ($ioe_id, NOW(), 7, 'old', 8);
  inc $ioe_id;
  dec $ioe_n;
}

--let $ttl_wait_condition = SELECT COUNT(*) = 0 FROM $ioe_table WHERE id >= $ioe_first_id AND id < $ioe_id
--let $ttl_wait_timeout = 30
--source suite/ndb_ttl/include/ttl_wait_expired.inc

--let $ioe_id = $ioe_first_id
--let $ioe_n = 16
while ($ioe_n)
{
  eval INSERT INTO $ioe_table (id, ttl_col) VALUES ($ioe_id, NOW() + INTERVAL 1 HOUR);
  inc $ioe_id;
  dec $ioe_n;
}

--enable_query_log
