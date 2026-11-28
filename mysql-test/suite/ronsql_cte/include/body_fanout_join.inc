# body_fanout_join.inc — RonSQL joins into a fanout table
# (PARTITION_HASH, RONDB-1074; storage/ndb/docs/
# partition_hash_fanout_join_plan.md), data-driven suite.
#
# Phase F0 pins the results before pruning.  Today a pushed join scans
# every fragment of a fanout table; after phases F1-F3 it scans only the
# z fragments of the base key.  The results must not change, so every
# case is a value compare against mysqld.  F5 adds the EXPLAIN pruning
# lines.
#
# Local tables:
#   fj_ent  parents: fe_id 1..30 (hash PK), fe_seg = fe_id % 4,
#           fe_region = fe_id % 3, fe_ref = NULL for every fifth row and
#           fe_id + 100 (no child) for fe_id > 25, else fe_id
#   fj_ev   fanout child: PK (fv_ent, fv_ts, fv_id), ordered,
#           PARTITION_HASH=1:2:4 over 8 partitions; 10 rows for each of
#           fv_ent 1..25, so parents 26..30 have no rows
#   fj_evk  twin of fj_ev with PARTITION BY KEY(fv_ent): one base key in
#           one fragment, so DBSPJ prunes its child scans today
#
# Case map (fj-N):
#   1  aggregate, INNER child scan by the base key into fj_ev
#   2  the same into fj_evk
#   3  aggregate, a few parents (filter on the root)
#   4  pass-through join into fj_ev
#   5  aggregate, root scan of fj_ev with base-key equality, lookup child
#   6  pass-through, root scan of fj_ev with base-key equality and a range
#      on the detail key
#   7  LEFT JOIN aggregate leaf on fj_ev, parents without rows
#   8  the same on fj_evk
#   9  fj_ev in a CTE body, the CTE joined by the base key
#  10  fj_ev in a CTE body with base-key equality

--source include/have_ndb.inc
--disable_warnings
call mtr.add_suppression("Schema dist coordinator detected timeout");
call mtr.add_suppression("Participant timeout");
--enable_warnings
--let $strict_diff=yes

--disable_query_log
--disable_warnings
CREATE TABLE fj_nums (
  n INT NOT NULL,
  PRIMARY KEY USING HASH (n)
) ENGINE=NDB;
CREATE TABLE fj_ent (
  fe_id     INT NOT NULL,
  fe_seg    INT NOT NULL,
  fe_region INT NOT NULL,
  fe_ref    INT NULL,
  PRIMARY KEY USING HASH (fe_id)
) ENGINE=NDB;
CREATE TABLE fj_ev (
  fv_ent INT NOT NULL,
  fv_ts  INT NOT NULL,
  fv_id  INT NOT NULL,
  fv_val INT NOT NULL,
  PRIMARY KEY (fv_ent, fv_ts, fv_id)
) ENGINE=NDB COMMENT="NDB_TABLE=PARTITION_HASH=1:2:4"
PARTITION BY KEY () PARTITIONS 8;
CREATE TABLE fj_evk (
  fv_ent INT NOT NULL,
  fv_ts  INT NOT NULL,
  fv_id  INT NOT NULL,
  fv_val INT NOT NULL,
  PRIMARY KEY (fv_ent, fv_ts, fv_id)
) ENGINE=NDB
PARTITION BY KEY (fv_ent) PARTITIONS 8;
INSERT INTO fj_nums VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);
INSERT INTO fj_ent
  SELECT a.n * 10 + b.n + 1,
         MOD(a.n * 10 + b.n + 1, 4),
         MOD(a.n * 10 + b.n + 1, 3),
         CASE WHEN MOD(a.n * 10 + b.n + 1, 5) = 0 THEN NULL
              WHEN a.n * 10 + b.n + 1 > 25 THEN a.n * 10 + b.n + 101
              ELSE a.n * 10 + b.n + 1 END
  FROM fj_nums a, fj_nums b WHERE a.n < 3;
INSERT INTO fj_ev
  SELECT e.fe_id, t.n, e.fe_id * 100 + t.n, MOD(e.fe_id * 7 + t.n, 50)
  FROM fj_ent e, fj_nums t WHERE e.fe_id <= 25;
INSERT INTO fj_evk SELECT * FROM fj_ev;
--enable_warnings
--enable_query_log

DELIMITER |;

--echo
--echo === fj-1: aggregate, child scan by the base key into the fanout table ===
let $QUERY=
SELECT e.fe_seg, COUNT(*) AS cnt, SUM(v.fv_val) AS total
FROM fj_ent AS e
JOIN fj_ev AS v ON v.fv_ent = e.fe_id
GROUP BY e.fe_seg;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT e.fe_seg, COUNT(*) AS cnt, SUM(v.fv_val) AS total
FROM fj_ent AS e
JOIN fj_ev AS v ON v.fv_ent = e.fe_id
GROUP BY e.fe_seg|

--echo
--echo === fj-2: the same into the PARTITION BY KEY twin ===
let $QUERY=
SELECT e.fe_seg, COUNT(*) AS cnt, SUM(v.fv_val) AS total
FROM fj_ent AS e
JOIN fj_evk AS v ON v.fv_ent = e.fe_id
GROUP BY e.fe_seg;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT e.fe_seg, COUNT(*) AS cnt, SUM(v.fv_val) AS total
FROM fj_ent AS e
JOIN fj_evk AS v ON v.fv_ent = e.fe_id
GROUP BY e.fe_seg|

--echo
--echo === fj-3: aggregate, a few parents ===
let $QUERY=
SELECT e.fe_id, COUNT(*) AS cnt, SUM(v.fv_val) AS total, MAX(v.fv_ts) AS last_ts
FROM fj_ent AS e
JOIN fj_ev AS v ON v.fv_ent = e.fe_id
WHERE e.fe_region = 1 AND e.fe_id < 12
GROUP BY e.fe_id;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT e.fe_id, COUNT(*) AS cnt, SUM(v.fv_val) AS total, MAX(v.fv_ts) AS last_ts
FROM fj_ent AS e
JOIN fj_ev AS v ON v.fv_ent = e.fe_id
WHERE e.fe_region = 1 AND e.fe_id < 12
GROUP BY e.fe_id|

--echo
--echo === fj-4: pass-through join into the fanout table ===
let $QUERY=
SELECT e.fe_id, v.fv_ts, v.fv_val
FROM fj_ent AS e
JOIN fj_ev AS v ON v.fv_ent = e.fe_id
WHERE e.fe_id < 4;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT e.fe_id, v.fv_ts, v.fv_val
FROM fj_ent AS e
JOIN fj_ev AS v ON v.fv_ent = e.fe_id
WHERE e.fe_id < 4|

--echo
--echo === fj-5: aggregate, root scan with base-key equality ===
let $QUERY=
SELECT e.fe_seg, COUNT(*) AS cnt, SUM(v.fv_val) AS total
FROM fj_ev AS v
JOIN fj_ent AS e ON e.fe_id = v.fv_ent
WHERE v.fv_ent = 7
GROUP BY e.fe_seg;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT e.fe_seg, COUNT(*) AS cnt, SUM(v.fv_val) AS total
FROM fj_ev AS v
JOIN fj_ent AS e ON e.fe_id = v.fv_ent
WHERE v.fv_ent = 7
GROUP BY e.fe_seg|

--echo
--echo === fj-6: pass-through, root base-key equality and a detail-key range ===
let $QUERY=
SELECT v.fv_ts, v.fv_val, e.fe_seg
FROM fj_ev AS v
JOIN fj_ent AS e ON e.fe_id = v.fv_ent
WHERE v.fv_ent = 7 AND v.fv_ts < 4;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT v.fv_ts, v.fv_val, e.fe_seg
FROM fj_ev AS v
JOIN fj_ent AS e ON e.fe_id = v.fv_ent
WHERE v.fv_ent = 7 AND v.fv_ts < 4|

--echo
--echo === fj-7: LEFT JOIN aggregate leaf on the fanout table ===
let $QUERY=
SELECT e.fe_seg, COUNT(*) AS cnt, COUNT(v.fv_id) AS matched,
       SUM(v.fv_val) AS total
FROM fj_ent AS e
LEFT JOIN fj_ev AS v ON v.fv_ent = e.fe_id
GROUP BY e.fe_seg;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT e.fe_seg, COUNT(*) AS cnt, COUNT(v.fv_id) AS matched,
       SUM(v.fv_val) AS total
FROM fj_ent AS e
LEFT JOIN fj_ev AS v ON v.fv_ent = e.fe_id
GROUP BY e.fe_seg|

--echo
--echo === fj-8: the same on the PARTITION BY KEY twin ===
let $QUERY=
SELECT e.fe_seg, COUNT(*) AS cnt, COUNT(v.fv_id) AS matched,
       SUM(v.fv_val) AS total
FROM fj_ent AS e
LEFT JOIN fj_evk AS v ON v.fv_ent = e.fe_id
GROUP BY e.fe_seg;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
SELECT e.fe_seg, COUNT(*) AS cnt, COUNT(v.fv_id) AS matched,
       SUM(v.fv_val) AS total
FROM fj_ent AS e
LEFT JOIN fj_evk AS v ON v.fv_ent = e.fe_id
GROUP BY e.fe_seg|

--echo
--echo === fj-9: fanout table in a CTE body, joined by the base key ===
let $QUERY=
WITH c AS (
  SELECT v.fv_ent AS k, SUM(v.fv_val) AS s, COUNT(*) AS rows_n
  FROM fj_ev AS v
  GROUP BY v.fv_ent
)
SELECT e.fe_seg, SUM(c.s) AS total, SUM(c.rows_n) AS cnt
FROM fj_ent AS e
JOIN c ON c.k = e.fe_id
GROUP BY e.fe_seg;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
--sorted_result
WITH c AS (
  SELECT v.fv_ent AS k, SUM(v.fv_val) AS s, COUNT(*) AS rows_n
  FROM fj_ev AS v
  GROUP BY v.fv_ent
)
SELECT e.fe_seg, SUM(c.s) AS total, SUM(c.rows_n) AS cnt
FROM fj_ent AS e
JOIN c ON c.k = e.fe_id
GROUP BY e.fe_seg|

--echo
--echo === fj-10: fanout table in a CTE body with base-key equality ===
let $QUERY=
WITH c AS (
  SELECT v.fv_ts AS t, SUM(v.fv_val) AS s
  FROM fj_ev AS v
  WHERE v.fv_ent = 7
  GROUP BY v.fv_ts
)
SELECT COUNT(*) AS cnt, SUM(c.s) AS total
FROM c;|
--source suite/ronsql/include/ronsql_compare.inc
--echo == Expected result ==
WITH c AS (
  SELECT v.fv_ts AS t, SUM(v.fv_val) AS s
  FROM fj_ev AS v
  WHERE v.fv_ent = 7
  GROUP BY v.fv_ts
)
SELECT COUNT(*) AS cnt, SUM(c.s) AS total
FROM c|

DELIMITER ;|

--disable_query_log
--disable_warnings
DROP TABLE fj_evk;
DROP TABLE fj_ev;
DROP TABLE fj_ent;
DROP TABLE fj_nums;
--enable_warnings
--enable_query_log
