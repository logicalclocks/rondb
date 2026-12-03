# Print the DBSPJ range scan counter deltas since ndb_spj_init_counts.inc:
#   range_scans_received   range scan tree nodes in the DBSPJ requests
#   pruned_received        of those, pruned per parent row (prune pattern)
#   const_pruned_received  of those, pruned by a constant key
#   range_scans_sent       SCAN_FRAGREQs sent for range scans, that is,
#                          fragment scans (local + remote)
--disable_query_log
SELECT
  SUM(IF(cur.counter_name = 'RANGE_SCANS_RECEIVED',
         cur.val - IFNULL(b.val, 0), 0)) AS range_scans_received,
  SUM(IF(cur.counter_name = 'PRUNED_RANGE_SCANS_RECEIVED',
         cur.val - IFNULL(b.val, 0), 0)) AS pruned_received,
  SUM(IF(cur.counter_name = 'CONST_PRUNED_RANGE_SCANS_RECEIVED',
         cur.val - IFNULL(b.val, 0), 0)) AS const_pruned_received,
  SUM(IF(cur.counter_name IN ('LOCAL_RANGE_SCANS_SENT',
                              'REMOTE_RANGE_SCANS_SENT'),
         cur.val - IFNULL(b.val, 0), 0)) AS range_scans_sent
FROM (SELECT counter_name, SUM(val) AS val
      FROM ndbinfo.counters
      WHERE block_name = 'DBSPJ'
      GROUP BY counter_name) AS cur
LEFT JOIN spj_counts_before AS b USING (counter_name);
DROP TEMPORARY TABLE spj_counts_before;
--enable_query_log
