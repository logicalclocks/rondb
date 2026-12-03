# The pushed joins of ndb_partition_hash_fanout_spj_upgrade.test, run in
# each phase of the rolling upgrade.  The results must be the same in
# every phase; the counters show whether the scans of ev were pruned.

--echo -- Data nodes that prune a child scan to a fanout interval
SELECT node_id,
       IF(maj > 26 OR (maj = 26 AND (mnr > 10 OR (mnr = 10 AND bld >= 1))),
          'yes', 'no') AS spj_fanout_prune
FROM (SELECT node_id,
             SUBSTRING_INDEX(v, '.', 1) + 0 AS maj,
             SUBSTRING_INDEX(SUBSTRING_INDEX(v, '.', 2), '.', -1) + 0 AS mnr,
             SUBSTRING_INDEX(v, '.', -1) + 0 AS bld
      FROM (SELECT DISTINCT node_id,
                   SUBSTRING_INDEX(node_version, '-', -1) AS v
            FROM ndbinfo.processes WHERE node_type = 'NDB') AS p) AS q
ORDER BY node_id;

--echo -- Child scan of ev by the base key, one parent row (entity 7)
--source suite/ndb/include/ndb_spj_init_counts.inc
--sorted_result
SELECT STRAIGHT_JOIN ent.entity_id, ev.ts, ev.val
FROM ent JOIN ev ON ev.entity_id = ent.entity_id
WHERE ent.region = 'EU' AND ev.ts < 5;
--source suite/ndb/include/ndb_spj_counts.inc

--echo -- Pushed root scan of ev with base-key equality (the DBTC interval)
--source suite/ndb/include/ndb_init_scan_counts.inc
--sorted_result
SELECT STRAIGHT_JOIN ev.ts, ev.id, segs.name
FROM ev JOIN segs ON segs.seg_id = ev.seg
WHERE ev.entity_id = 7 AND ev.ts < 5;
--source suite/ndb/include/ndb_scan_counts.inc
