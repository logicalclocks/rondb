# Snapshot the DBSPJ range scan counters of ndbinfo.counters (summed over
# all data nodes and DBSPJ instances).  ndb_spj_counts.inc prints the
# deltas.  Use them only while no other session runs pushed joins.
--disable_query_log
--disable_result_log
DROP TEMPORARY TABLE IF EXISTS spj_counts_before;
CREATE TEMPORARY TABLE spj_counts_before ENGINE=InnoDB
  SELECT counter_name, SUM(val) AS val
  FROM ndbinfo.counters
  WHERE block_name = 'DBSPJ'
  GROUP BY counter_name;
--enable_result_log
--enable_query_log
