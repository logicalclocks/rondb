# Fanout tables in pushed joins: fragment pruning

Status: APPROVED 2026-11-28 (decisions in §6). F0 is committed
(`a30d4c37cfe`, findings in §8) and its tests are recorded
(`23fbf1853b1`); N1 (§8.3) is fixed (`415e660f4b5`). F1 is committed
and tested, F2 to F5 too (§9), and F6 came with them; F7, the
benchmark, is committed and runs (§9).

This is RONDB-1074 Phase 5 ("DBSPJ", deferred on 2026-07-02 in
`partition_hash_fanout_plan.md`), extended to the NDB API and to RonSQL.
`partition_hash_fanout_spj_worklog.md` keeps the machinery study it builds
on. Its line numbers are from the 25.10 branch; the ones below are from
`RONDB-1124-ronsql-fixes` (16a6ce05baa).

## 1. The goal

A fanout table (`COMMENT="NDB_TABLE=PARTITION_HASH=x:y:z"`) keeps all rows
of one base key (the first `x` primary-key columns) in exactly `z`
fragments. Plain NDB API scans with equality on the base key already
scan only those `z` fragments (RONDB-1074 Phase 4: interval flag in
SCAN_TABREQ, DBTC resolves `H..H+z-1`).

Pushed joins do not prune on fanout tables. Every root scan and every
child scan of a fanout table visits every fragment:

| Where | What happens today |
|-------|--------------------|
| `NdbQueryIndexScanOperationDefImpl::checkPrunable` (NdbQueryBuilder.cpp:2452) | returns "not prunable" when `m_base_partition_fanout > 1`, so the root scan of a pushed join scans every fragment |
| `appendPrunePattern` (NdbQueryBuilder.cpp:3102) | does not push a child prune pattern for fanout tables |
| `Dbspj::parseScanFrag` (DbspjMain.cpp:12705-12737) | drops `T_PRUNE_PATTERN` / `T_CONST_PRUNE` on fanout tables (protects against pre-fanout clients) |

The results are correct, but with 64 fragments and `z = 8` a child scan
keyed on the base key visits 64 fragments per parent row where 8 would
do. The goal: a join that reaches a fanout table through its base key
visits only the `z` fragments that can hold the rows, both at the root
and in child scans, for RonSQL and for mysqld pushed joins (both build on
NdbQueryBuilder).

Typical shape (an entity star, see `star_schema_chain_plan.md` §7):

```sql
-- events: PRIMARY KEY(entity_id, ts, id), PARTITION_HASH=1:2:8
SELECT e.segment, COUNT(*), SUM(ev.value)
FROM entity AS e
JOIN events AS ev ON ev.entity_id = e.entity_id
WHERE e.region = 'EU'
GROUP BY e.segment;
```

Today the `events` child scan visits every fragment for every `entity` row.
After this plan it visits the 8 fragments of that entity.

## 2. What already exists

- **DBTC root interval pruning:** `execSCAN_TABREQ` reads the interval
  flag (`storedProcId` bit 31) and resolves `fanout` raw hashes from the
  grouped base hash (DbtcMain.cpp:17641-17700, 18258). SPJ root scans go
  through the same SCAN_TABREQ, so DBTC needs no change for the root.
- **API base hash:** `compute_base_hash_from_key_parts`
  (NdbScanOperation.cpp:934) computes the grouped base hash for plain
  scans (`SPS_PARTITION_HASH_INTERVAL`). NdbQuery can reuse it.
- **DBSPJ table metadata:** `TableRecord::m_partition_hash_{base_key_count,
  detail_key_count, fanout}` (Dbspj.hpp:182-184, filled by TC_SCHVERREQ).
  Index table records carry the base table's values.
- **Child PK lookups on fanout tables** already route by the composed hash
  (`Dbspj::computeHash` → `handle_partition_hash`, DbspjMain.cpp:11674).
  Only scans are affected.
- **DBSPJ prune machinery:** `T_CONST_PRUNE` (one fragment, resolved in
  `execDIH_SCAN_TAB_CONF` :12888-12978) and `T_PRUNE_PATTERN` (per parent row,
  `scanFrag_parent_row` :13235, `computePartitionHash` :11853, `getNodes`
  :11956, `scanFrag_findFrag` :13222). Both assume one prune key → one
  fragment.

## 3. Design

### 3.1 Wire

- **Child scans:** a new bit `SF_PRUNE_INTERVAL = 0x100000` in
  `QN_ScanFragNode` requestInfo (`QueryTree.hpp`, after `SF_PARALLEL
  0x80000`; free per the worklog). It means the prune pattern holds the
  base-key prefix only, and the scan covers the fanout interval of the
  grouped base hash.
- **Root scans:** the existing SCAN_TABREQ interval flag (`storedProcId`
  bit 31) with `distributionKey` = grouped base hash. It shares the
  extended-bit area with FRAGS_PER_WORKER (bits 16-17), with no overlap.
- **Version gate:** the API sends `SF_PRUNE_INTERVAL` only when every data
  node supports it, through a new `ndbd_support_spj_fanout_prune()`. The
  existing `ndbd_support_partition_hash_fanout()` is not enough: GA
  versions with fanout tables (25.10.15+, 26.02.6+) have a DBSPJ that
  drops the prune pattern. That is still correct, but the API must not
  rely on what an older DBSPJ does with the bit (unknown SF_* bits are
  ignored today). The root interval needs only the existing gate.

### 3.2 DBSPJ

1. **Parse** (`parseScanFrag`): on a table with fanout > 1, prune info with
   `SF_PRUNE_INTERVAL` sets a new `TreeNode::T_PRUNE_INTERVAL` bit next to
   `T_CONST_PRUNE` / `T_PRUNE_PATTERN`. Without the flag it is dropped, as
   today (old clients). The flag on a table without fanout fails the query
   (`DbspjErr::InvalidRequest`, per `tiered_response_policy.md`: the bit
   comes from the API).
2. **Base hash:** new `Dbspj::computeBasePartitionHash`, modelled on
   `computePartitionHash`. It hashes the base-key columns of the prune key
   (xfrm for charset and varlen as today) and returns the grouped hash
   `(h / z) * z`.
3. **`T_CONST_PRUNE` + interval** (`execDIH_SCAN_TAB_CONF`): `fragCount = z`
   instead of 1. Handle `i` is resolved through `getNodes` with raw hash
   `H + i` (`distr_key_indicator = 0`; the worklog confirmed that
   `getNodes` reads `hashInfo[1]`). The ranges stay shared from the first
   handle, as for a non-pruned scan. So `scanFrag_send` and the NEXTREQ /
   repeat paths have to treat const-interval as "shared ranges", not
   "per-handle ranges". Their discriminator becomes `T_PRUNE_PATTERN`-only.
   This also fixes the `keysToSend` accounting and the
   `releaseAtSend` lifetime.
4. **`T_PRUNE_PATTERN` + interval** (`scanFrag_parent_row`): for each
   parent row, compute `H` once, then for `i` in `[0, z)` call
   `getNodes(H+i)` → `scanFrag_findFrag` and append the same expanded
   range (and the same parameter section) to each target handle. The
   range/param append at the end of `scanFrag_parent_row` becomes a
   helper that takes the handle. The key is expanded once; the copies are appended and the
   source section is released afterwards. `scanFrag_fixupBound` embeds the
   same correlation (or the global agg range number, §3.4) in every copy,
   which is right, since it is the same parent row. Overlapping intervals
   from different parent rows add ranges to the same handle, as two
   parent rows on one fragment do today.
5. **Completion:** `scanFrag_parent_batch_complete` counts pruned handles
   without ranges as complete (confirmed in F0, §8). Fanout handles with
   ranges start like any pruned handle.
6. **Cleanup:** per-handle `m_rangePtrI` / `m_paramPtrI` release in
   `scanFrag_release_rangekeys` / `scanFrag_parent_batch_cleanup` /
   `scanFrag_cleanup` (:15754-15876). Interval handles must not double-free
   the shared const-prune ranges.

### 3.3 NDB API

- `checkPrunable` (root): on a fanout table, when the bounds are equal on
  the base-key prefix (in PK order, the restriction of
  `NdbIndexScanOperation::setBound`), compute the grouped base hash and
  return "interval". NdbQueryImpl sets `DistributionKeyFlag` plus the
  interval flag in SCAN_TABREQ (NdbQueryOperation.cpp:4897). A root with
  several ranges in different intervals is not pruned (as for plain
  scans).
- `appendPrunePattern` (child): on a fanout table, emit the pattern for the
  base-key prefix columns only, plus `SF_PRUNE_INTERVAL`. Gated by §3.1.
- Remove both fanout bail-outs once their replacement is in.

### 3.4 Join aggregation (RONDB-733 paths)

- **Pruned root:** DBTC still fans JOIN_AGG_SETUP out to every data node
  (P2c, DIH-independent). Nodes without a scanned fragment complete with
  empty states. That is correct and needs a test. Sending SETUP only to the
  nodes of the interval is a later optimization (decision D2).
- **Outer-joined aggregate scan leaf:** the match bitmask is ORed across
  fragments (`mergeAggMatchBitmask`, DbspjMain.cpp:10803). That is correct
  only if a range has the same number in every fragment. For outer-join
  agg leaves, `scanFrag_parent_row` numbers ranges with a request-global
  `m_agg_range_cnt++` and embeds it as the correlation (:13433-13457), so
  the copies sent to the `z` fragments carry the same number and the OR
  means "matched in any fragment". To verify: DBLQH sets the bit by the
  embedded range number, not by the position in its own range list. The
  same question applies today to pruned (non-fanout) outer-join agg
  leaves, so the test covers both.
- **CTE roots:** they stay unpruned (`cte_scan_start` maps virtual
  fragments by `m_rootFragId`). Fanout pruning applies to real-table scans
  inside CTE bodies like everywhere else, except the first scan of a CTE
  body: since `57d5ae5a34f` each worker scans its share of that table
  (`cte_architecture.html` §13.4), and `scanFrag_dropPruneKey` drops its
  prune key, so a constant base key there does not prune. F1's
  interval bit must be dropped with the other prune bits.

### 3.5 RonSQL

Pruning is decided in NdbQueryBuilder, so RonSQL works without changes.
Three small additions make it visible and more likely:

- **EXPLAIN:** on root and child scans of fanout tables, print
  `Pruning: fanout interval of <z> fragments on (<base key cols>)` when
  the bounds cover the base key by equality, and `Pruning: none` with the
  reason otherwise. The decision mirrors the API rule. Tests grep it as
  fatal.
- **Index choice:** when a child's join keys cover the base key, prefer an
  ordered index whose prefix is the base key (normally the PK ordered
  index), so the child scan is prunable (decision D4).
- **Single-table RonSQL scans** go through `NdbIndexScanOperation` and are
  already interval-pruned (Phase 4). One EXPLAIN pin documents that.

## 4. Phases

| Phase | Content | Depends on |
|-------|---------|------------|
| F0 | Finish the worklog's step-1 verifications on the 26.10 code (completion accounting, repeat/NEXTREQ with several active pruned handles, cleanup, DBLQH match-bit indexing) and write the failing-first tests (F6) | — |
| F1 | DBSPJ: `T_PRUNE_INTERVAL`, `computeBasePartitionHash`, `T_CONST_PRUNE` interval expansion, shared-range discriminator | F0 |
| F2 | DBSPJ: `T_PRUNE_PATTERN` interval expansion per parent row, append helper, cleanup audit | F1 |
| F3 | NDB API: root interval via SCAN_TABREQ, child pattern + `SF_PRUNE_INTERVAL`, version gate, bail-outs removed | F1, F2 |
| F4 | Join-aggregation checks: pruned root with SETUP on all nodes, outer-join agg leaf bitmask over interval ranges | F3 |
| F5 | RonSQL: EXPLAIN pruning line, base-key index preference | F3 |
| F6 | Tests (below) | each phase adds its own |
| F7 | Benchmark: TPC-H with `lineitem` and `partsupp` as fanout tables (`.load_tpch --fanout z`) against their partitioning by key, fragments scanned and latency per query (`.bench_tpch`) | F5 |

Each phase is one commit or a few, and each needs your approval before it
moves from its worktree into the branch.

## 5. Tests

How to count fragments: the DBSPJ counters in `ndbinfo.counters`
(`RANGE_SCANS_RECEIVED`, `PRUNED_RANGE_SCANS_RECEIVED`,
`CONST_PRUNED_RANGE_SCANS_RECEIVED`, and `LOCAL_RANGE_SCANS_SENT` +
`REMOTE_RANGE_SCANS_SENT` for the fragment scans sent; §8) and
`Ndb_pruned_scan_count` for mysqld roots. A pruned child scan visits `z`
fragments per distinct base key; an unpruned one visits all of them.

- **NDB API (testPartitioning, new `fanout_spj_*` cases; tables created
  through mysqld, as the project rules require):**
  - parent lookup driving a child scan by base key;
  - parent scan driving a child scan, with many parent rows mapping to the
    same, overlapping and different intervals;
  - a child with bounds beyond the base key (`entity_id = ? AND ts >
    ?`);
  - a const-pruned child (constant base key);
  - a root scan with base-key equality;
  - pushed against non-pushed row equality;
  - multi-batch (repeat / NEXTREQ with several active handles);
  - scan close while interval handles are active;
  - the section-memory error inserts 17060-17131 on the new append path;
  - `z = 1` unchanged.
- **mysqld MTR (`ndb_partition_hash_fanout_spj`):** pushed-join EXPLAIN
  and results on fanout tables (INNER and LEFT, ref access on the base
  key), counter deltas, and the existing `ndb_partition_hash_fanout*` and
  `ndb_join_pushdown*` suites as regression.
- **RonSQL (`ronsql_cte` family `body_fanout_join.inc` ×5 topologies):**
  - aggregate and pass-through joins into a fanout table by base key;
  - root base-key equality;
  - a LEFT JOIN aggregate leaf on a fanout table (bitmask over intervals);
  - a fanout table inside a CTE body;
  - EXPLAIN pruning pins;
  - value compares against mysqld.
- **Mixed versions:** an old data node in the cluster means no
  `SF_PRUNE_INTERVAL`, which means unpruned and correct
  (`ndb_partition_hash_fanout_upgrade` extended).
- **Node restart** during pruned SPJ scans (fragment moves between `getNodes`
  calls are handled like today's per-row `getNodes`).

## 6. Decisions (2026-11-28)

- **D1, version gate:** a new `ndbd_support_spj_fanout_prune()` at the
  version this ships in. `ndbd_support_partition_hash_fanout()` alone is
  not enough (§3.1).
- **D2, JOIN_AGG_SETUP fan-out:** SETUP stays on every node for pruned
  roots in v1. Restricting it to the nodes of the interval is a later
  optimization.
- **D3, branches:** 26.10 only for now. A backport to 26.02 / 25.10, where
  fanout tables exist, is a separate decision once this has run in 26.10,
  since it carries the DBSPJ change into GA lines.
- **D4, RonSQL index preference:** prefer the base-key index for child
  scans when the join keys cover the base key.

## 7. Risks

| Risk | Mitigation |
|------|------------|
| Section ownership with `z` copies of one range (leaks, double free) | One expansion, explicit copies, cleanup audit in F0, section error inserts in F6 |
| Range accounting across shared / per-handle modes (`keysToSend`, `releaseAtSend`, repeat) | One discriminator (`T_PRUNE_PATTERN` = per-handle), tests with multi-batch repeat |
| Outer-join agg bitmask with ranges spread over handles | §3.4 verification, LEFT-leaf tests on fanout and on PARTITION BY KEY tables |
| Old DBSPJ, new API | Version gate; old DBSPJ drops prune info on fanout tables anyway |
| `getNodes` cost: `z` calls per parent row | One per distinct `H` per batch (memoize the last `H`); F7 measures it |

## 8. F0 findings (2026-11-28)

Read on `RONDB-1124-ronsql-fixes` at `fc76d6f812c`. Line numbers are in
`DbspjMain.cpp` unless a file is named.

### 8.1 The design holds

- **Const prune is resolved in `execDIH_SCAN_TAB_CONF`** (:12888 sets
  `fragCount = 1`, :12951-12978 hashes the key, calls `getNodes` and fills
  the one handle), not in `scanFrag_prepare`. F1's interval expansion goes
  there: `fragCount = z`, then `getNodes(H + i)` for each of the `z`
  handles. `data.m_frags_complete = data.m_fragCount` (:13002) already
  follows `fragCount`.
- **`getNodes` takes the raw hash from `hashInfo[1]`** with
  `distr_key_indicator = 0` (:11963), so `H + i` needs no new variant.
- **Completion:** `scanFrag_parent_batch_complete` (:13680) treats every
  scan without `T_PRUNE_PATTERN` as "ranges on the first handle, start all
  handles", const prune included, and for `T_PRUNE_PATTERN` marks the
  handles without ranges complete. Both modes work for intervals
  unchanged.
- **Cleanup:** `scanFrag_release_rangekeys` (:15764) and
  `scanFrag_cleanup` (:15858) already tell the modes apart by
  `T_PRUNE_PATTERN` alone, so a const interval's shared ranges are freed
  once from the first handle, and pattern copies once per handle. No
  double free as long as every copy is its own section.
- **Repeat:** only `T_REDUCE_KEYS` scans save and restore ranges
  (`removeMatchedKeys` :14873, `scanFrag_parent_batch_repeat` :14733), and
  `T_REDUCE_KEYS` is set only for unpruned firstMatch leaves (:3548).
  Pruned repeatable scans keep their per-handle ranges
  (`releaseAtSend = !repeatable`, :14270). Interval copies behave the
  same. Keep the :3548 check on both prune bits, so an interval scan never
  gets `T_REDUCE_KEYS`.
- **Outer-join aggregate leaf (plan §3.4): verified.** DBLQH takes the
  range number from the range header (`DblqhMain.cpp:27052`,
  `(firstWord & 0xFFF0) >> 4`), which `scanFrag_fixupBound` filled with
  the request-global `m_agg_range_cnt` index (:13439). DBSPJ sends the
  global count as the bitmask size (:14446, :14483), and DBLQH sizes its
  bitmask by it (`DblqhMain.cpp:28629`). So `z` copies of one range carry
  the same number on every fragment, and the OR in `mergeAggMatchBitmask`
  (:10849) means "matched on some fragment".
- **DBSPJ counter names** (`ha_ndbinfo_sql.cc:198-238`):
  `RANGE_SCANS_RECEIVED`, `PRUNED_RANGE_SCANS_RECEIVED`,
  `CONST_PRUNED_RANGE_SCANS_RECEIVED`, `LOCAL_RANGE_SCANS_SENT`,
  `REMOTE_RANGE_SCANS_SENT`. `join_pushdown.inc:4010-4106` reads them the
  same way.

### 8.2 Sites F1 has to change

| Site | Today | With intervals |
|------|-------|----------------|
| `scanFrag_send` `keysToSend` (:13933) | per-handle sum when either prune bit is set | per-handle only for `T_PRUNE_PATTERN`; a const interval counts like an unpruned scan (`rangeCnt * frags_not_started`) |
| `scanFrag_send` range source (:14045, :14267) | each handle sends its own ranges when either prune bit is set | for a const interval the other `z - 1` handles have no ranges of their own: they would send no bounds, that is, scan the whole fragment. The discriminator must become `T_PRUNE_PATTERN` alone. For `z = 1` this is the same behaviour (one handle, `releaseAtSend = !repeatable && frags_not_started == 1`) |
| `estmMaxKeys` (:13890) | an unpruned scan multiplies the fanout estimate by `fragCount` | an interval scan reaches `z` fragments per key: multiply by `z` (an estimate only) |
| `T_SCAN_PARALLEL` (:12739) | never set on a const-pruned scan (one fragment) | a const interval has `z` fragments; allow `T_SCAN_PARALLEL` when the API asked for it |

### 8.3 New: a wrong result, not specific to fanout tables (N1, fixed)

Confirmed by `ronsql_cte_dd_pruned_left_null` pl-2 (COUNT(*) 15/15/15
instead of 16/17/17) and fixed in `415e660f4b5`: both NULL branches now
share `scanFrag_nullKeyParentRow()`. The finding as written in F0:

In `scanFrag_parent_row`, a NULL in the `T_PRUNE_PATTERN` key returns at
:13289-13303, before the key-pattern NULL branch (:13400-13429) that sends
the NULL-extended row of an outer-joined aggregate leaf
(`sendJoinAggNullRow`) or of an outer-joined aggregate ancestor
(`propagateNullToAggLeaf`). The prune key holds the distribution key
columns of the bound, so a NULL there is a NULL in the key too. The parent
row then gets no range number either, so the completion pass
(`handleAggLeafScanComplete`) does not inject it.

Shape: `t LEFT JOIN c ON c.k = t.nullable_col` with aggregation, where
`c` is a child index scan pruned on its distribution key (`PARTITION BY
KEY(k)`, ordered index on `k`). Each parent row with a NULL key should
count once, NULL-extended, and probably does not. Not fanout-specific:
any pruned outer-joined aggregate scan leaf can hit it today. F2 would
send fanout children down the same path. Probe:
`ronsql_cte_dd_pruned_left_null` (§8.4); if it fails, the fix is to run
the NULL handling of the key branch in the prune branch too, before F2.

### 8.4 Tests written in F0

These tests pin today's behaviour. The phases that change it re-record
them, so each change shows in the result diff.

- **mysqld, `ndb.ndb_partition_hash_fanout_spj`:** pushed joins on a
  fanout table `ev` and on its `PARTITION BY KEY(entity_id)` twin `evk`:
  results against the twin, EXPLAIN (pushed), the DBSPJ counter deltas of
  a child scan by base key (today: `ev` not pruned, a range scan to all 8
  fragments; `evk` pruned), the root-scan `ndb_pruned_scan_count` (today
  0 on `ev`, 1 on `evk`), a LEFT JOIN with a parent without rows, and a
  multi-batch join (10 000 child rows) compared pushed against not pushed.
  The root table `ent` has one partition, so each query is one DBSPJ
  request and the counters are deterministic.
- **RonSQL, `ronsql_cte_dd_fanout_join` ×5 topologies**
  (`body_fanout_join.inc`): aggregate and pass-through joins into a fanout
  table and into its `PARTITION BY KEY` twin, a root with base-key
  equality, a LEFT JOIN aggregate leaf with parents without rows, a fanout
  table in a CTE body; value compares against mysqld. EXPLAIN pruning pins
  come with F5. fj-11 to fj-13 came with `57d5ae5a34f`: CTE body tables
  with more and with fewer fragments than the main table (fj-9 has that
  in four of the five suites, which stopped the data nodes), and a CTE
  query with a partition-key equality on its main scan.
- **RonSQL, `ronsql_cte_dd_pruned_left_null`** (base suite): the N1 probe
  on the `PARTITION BY KEY` twin, plus the same query on the fanout
  table, which is unpruned today.
- **NDB API (`testPartitioning` `fanout_spj_*`)** come with F3, since they
  need the API change. The existing `fanout_*` cases create their tables
  through the NDB API and are registered in no `run-test/*.txt` file; the
  new cases follow the project rule and use tables created through mysqld.

## 9. Progress

- **F1 (2026-11-28, rebased, committed and tested 2026-11-30):** `SF_PRUNE_INTERVAL` (`QueryTree.hpp`)
  and `T_PRUNE_INTERVAL` (`Dbspj.hpp`). `parseScanFrag` sets the bit for
  a constant base key on a fanout table, rejects the flag without
  `SF_PRUNE_PATTERN` or on a table without fanout (Tier B,
  `VT_SPJ_SCAN_FRAG_FLAG_INCONSISTENCY`, error 20002), and still drops a
  prune pattern with the flag until F2. `computeBasePartitionHash`
  hashes the base-key columns as `handle_partition_hash` does and
  returns the grouped hash; it refuses a prune key that is not exactly
  the base-key columns (20007). `execDIH_SCAN_TAB_CONF` gives a const
  interval `fanout` handles, resolved through `getNodes(H + i)`, with
  the ranges shared on the first handle; a fanout above the DIH fragment
  count fails the request (20014). `estmMaxKeys`, `keysToSend` and the
  range source in `scanFrag_send` test `T_PRUNE_PATTERN` alone, which
  leaves a one-fragment const prune as it was. `T_SCAN_PARALLEL` is
  allowed on a const interval. No API sends the flag before F3, so F1
  changes no behaviour except through the shared-range check. Rebased
  on `57d5ae5a34f`: `scanFrag_dropPruneKey` also clears
  `T_PRUNE_INTERVAL`, so the first scan of a CTE body and the main
  query's first scan never take the interval path. P-62 in
  `testSpjMalformed` (`ndb_spj.test_spj_malformed_p62`) sends the
  refused requests with raw signals, each after a control that must be
  accepted; the controls of the key checks scan the interval of a
  correct base key.
- **F2 (2026-11-30, committed and tested):** `parseScanFrag` keeps a prune pattern
  with `SF_PRUNE_INTERVAL` on a fanout table and sets
  `T_PRUNE_INTERVAL` (the drop until F2 is gone). `scanFrag_parent_row`
  hashes the parent row's base key once (`computeBasePartitionHash`),
  builds and fixes up the range once (one correlation, or one
  aggregation range number for an outer-joined aggregate leaf, §3.4),
  and appends a copy to the handle of each fragment of `getNodes(H +
  i)`, `i < fanout`, setting each handle's `m_ref` as a one-fragment
  prune does. The append moved to `scanFrag_appendRange`, which also
  appends the parameters (`T_ATTRINFO_CONSTRUCTED`), so every handle
  owns its own copies; it now gives a new parameter section to the
  handle before `expand()`, so the section is released if `expand()`
  fails. Cleanup needs no change: `scanFrag_release_rangekeys` and
  `scanFrag_cleanup` release per handle when `T_PRUNE_PATTERN` is set
  (§8.1). `estmMaxKeys` multiplies by the fanout for a pattern
  interval. No API sends the flag before F3, so for today's clients F2
  only moves the append into the helper. P-62d in `testSpjMalformed`
  sends a prune pattern built from two parent columns with the flag
  (a control that must be accepted) and one with a column missing
  (20007 at the first parent row).
- **F3 (2026-12-01, committed and tested):** the NDB API side.
  `ndbd_support_spj_fanout_prune()` (`ndb_version.h.in`, 26.10.1) gates
  `SF_PRUNE_INTERVAL` (decision D1). Root: on a fanout table,
  `NdbQueryIndexScanOperationDefImpl::checkPrunable` takes the base-key
  prefix of an index whose first columns are the base-key columns (the
  rule of `NdbIndexScanOperation::setBound` for plain scans), requires
  equal bounds on it in every range, and returns the grouped base hash
  of `compute_base_hash_from_key_parts` (now shared from
  `NdbScanOperation.cpp`, with `index_has_base_partition_prefix`,
  declared in `NdbDictionaryImpl.hpp`); all ranges must give the same
  interval. `NdbQueryImpl` keeps it as `Prune_Interval`, which sets the
  interval flag (`storedProcId` bit 31) with the distribution key flag
  in SCAN_TABREQ and gives the root `fanout` workers. Only
  `ndbd_support_partition_hash_fanout()` is needed there, since DBTC
  maps the interval. `isPrunable` reports an interval as pruned, so
  mysqld counts it in `Ndb_pruned_scan_count`, as for plain scans.
  Child: `appendPrunePattern` builds the pattern from the base-key
  columns of such an index, bound equal on them, and sets
  `SF_PRUNE_PATTERN | SF_PRUNE_INTERVAL`; the item of each key value
  moved to `appendPruneValue`. Both fanout bail-outs are gone. A query
  with CTEs is still never pruned at the root (`NdbQueryImpl::
  isPrunable`). `ndb.ndb_partition_hash_fanout_spj`: the texts of
  cases 1 and 4 describe the pruning, and case 1b, one parent row,
  pins 4 fragment scans on `ev` (8 without pruning); the counter lines
  are re-recorded. Case 1 still sends 8 on `ev`, since entities 7 and
  99 lie in different intervals.
- **F3 tests (2026-12-01, committed and tested):** the rest of §5, through mysqld
  instead of new `testPartitioning` cases. mysqld reaches every shape
  §5 lists, including the two that looked NDB-API-only: a constant
  base key in a child's key (`ON y.e = 7 AND y.t = x.c`) gives a
  constant interval, and a base key from a table outside the pushed
  join (an InnoDB outer table) is a query parameter, which DBSPJ
  expands into a constant interval too. The tables are created through
  mysqld, as the project rule requires.
  - `ndb_spj.ndb_spj_robust_fanout_fault_matrix`: the DBSPJ error
    inserts of `ndb_spj_robust_fault_matrix` plus 17535, 17538, 17539
    and the new 17542 against six fanout shapes (a prune pattern from
    parent rows of one base key and of many, the latter with a pushed
    condition on a parent column so the parameters are copied to each
    handle; mysqld pushes no scan child under a lookup root, so every
    shape has a scan root, and none has an equality on the parent's
    join column, which mysqld would propagate to the child as a
    constant, leaving it no parent; the root
    interval; a constant interval; a parameter interval; a grandchild
    under an interval child), each failing with an allowed error or
    returning the reference result, with the DIH scan and fragment scan
    levels checked after each run. The reference runs print the DBSPJ
    counters of each shape and compare against the joins without
    pushdown. Then each shape runs with `LIMIT 1`, so the scan is closed
    while interval handles still have rows to send (except the parameter
    shape: with `LIMIT 1` mysqld treats the child as semi-joined and
    does not push it, since its key refers to the outer table), and the leak dumps
    run at the end. 17542 (`ERROR_codes.txt`) fails in the loop of
    `scanFrag_parent_row` over a parent row's interval after the range
    went to the first fragment, so an aborted request holds a partial
    set of copies; it must fire in the three shapes with a prune
    pattern on the fanout table.
  - `ndb_spj.ndb_spj_robust_fanout_nodefail`: data node 2 killed while
    a pushed join runs whose child scan has interval handles on both
    nodes (5112 repeats the ranges, as in `ndb_spj_robust_nodefail`);
    the query ends, nothing is left open or leaked, and the join gives
    the reference result after the restart.
  - `ndb.ndb_partition_hash_fanout_spj_upgrade`: a rolling upgrade from
    an `ndbmtd_v2` with fanout tables but before 26.10.1; the child scan
    stays unpruned while any old data node is connected and is pruned
    once both are upgraded, the pushed root is pruned in every phase,
    and the results do not change. It is skipped with another
    `ndbmtd_v2` (`ndb_partition_hash_fanout_upgrade` needs one from
    before fanout tables). It passed with a 26.02.15
    `ndbmtd_v2` (2026-12-01) once a 26.10 mysqld could create its
    events on 26.02 data nodes again (`aaeaa15a6ad`: the NDB API sent
    the whole 4096-bit attribute mask in CREATE_EVNT_REQ, which a
    25.10 / 26.02 DBDICT refuses beyond 16 words).
  - Multi-batch repeat with several active handles is case 5 of
    `ndb.ndb_partition_hash_fanout_spj`; `z = 1` is every table without
    fanout, unchanged.
- **F4 (2026-12-01, committed and tested):** no code change. D2 holds:
  `sendJoinAggSetupReqs` sends SETUP to every connected data node
  whatever the scan covers, and a pruned root (`Prune_Interval`) is
  scanned by `fanout` workers with one fragment each
  (`scanParallelism` = the worker count), as a one-fragment prune is by
  one. The outer-join leaf bitmask was verified in F0 (§8.1).
  `ndb.ndb_partition_hash_fanout_spj_agg` runs mysqld's pushed join
  aggregation on the fanout table against its `PARTITION BY KEY` twin
  and against the aggregation in mysqld: an aggregate leaf from one
  parent row and from all (DBSPJ counters), an outer-joined aggregate
  leaf with an entity matched on all 4 fragments of its interval, one
  matched on one (one event), one without rows and NULL join keys, and
  an aggregated root scan pruned to an interval
  (`ndb_pruned_scan_count`), ending with the leak dumps.
- **F5 (2026-12-01, committed and tested):** RonSQL only (`RonSQLPreparer`).
  - EXPLAIN prints a `Pruning:` line for each scan of a table with
    partition hash fanout, and no line for other tables: `Pruning:
    fanout interval of <z> fragments on (<base key columns>)`, or
    `Pruning: none (<reason>)`. The decision mirrors the API:
    - a child index scan (next to its Key and Bounds lines): the rule
      of `appendPrunePattern` (`child_fanout_reason`): every data node
      at `ndbd_support_spj_fanout_prune()`, an index starting with the
      base key, and each base-key column a join key or a constant
      equality bound (one operand on both sides);
    - a join root (after `Root access:`): none for the first scan of a
      CTE body and for any root of a query with CTEs; else the scan
      config's bounds (`scan_config_fanout_reason`): a data node at
      `ndbd_support_partition_hash_fanout()`, an index starting with
      the base key, equality on every base-key column, and no IN list
      with several values on one; a `PK_INDEX_SCAN` is equal on the
      whole primary key;
    - a CTE body of one scan, which prints no join plan: none, under
      its `Body root:` line;
    - a single-table scan (after the index lines): the same rule as a
      root, the one `NdbIndexScanOperation::setBound` applies.
  - D4: `assign_child_index_bounds` re-selects a child's ordered index
    among the candidates that start with the join keys; when the join
    keys hold the base key of a fanout table, a candidate starting with
    the base key now wins over one that does not, before the bound
    score. Other tables keep their plans.
  - `body_fanout_join.inc` (5 topologies) pins the lines with fatal
    greps: the interval of fj-1, fj-5, fj-7 and the new single-table
    fj-14, no line for the `PARTITION BY KEY` twin (fj-2), none for
    the CTE body of fj-10; fj-15 (new table `fj_evx` with index
    `k_tev (fv_ts, fv_ent, fv_val)`) joins on (fv_ent, fv_ts) with a
    bound on fv_val that `k_tev` would bind, and D4 keeps PRIMARY,
    pruned; fj-16 joins on fv_ts, where only `k_tev` fits: none, the
    index does not start with the base key. Each new case is a value
    compare against mysqld too.
- **F7 (2026-12-01, committed and run):** TPC-H instead of an entity
  star (`ffcc5e83ace`, rondb-cli). `lineitem` and `partsupp` have
  primary keys of two columns, the first one their partitioning key, so
  they can be fanout tables on it, and their partitioning by key is the
  layout to compare with.
  - `.load_tpch [SF] [T] [B] --fanout Z` creates both with
    `PARTITION_HASH=1:1:Z` and the default partition count (`Z = 1`,
    the default, is `PARTITION BY KEY (l_orderkey)` / `(ps_partkey)`),
    refuses a `Z` above the partition count of `tpch.region`, and drops
    and creates again a table that exists in another layout.
  - `.bench_tpch` names the layout in each summary and gives the
    fragment scans the pushed joins started per request (`frags`, the
    DBSPJ `LOCAL_RANGE_SCANS_SENT + REMOTE_RANGE_SCANS_SENT +
    LOCAL_TABLE_SCANS_SENT` of `ndbinfo.counters` around the timed
    requests), and every DBSPJ counter that moved after each run.
    `operations_per_fragment.tot_frag_scans` would miss the scans that
    query thread blocks run (DBLQH counts them only in an LDM block).
  - First run (2026-12-01): the unit tests passed, and the comparison
    ran with `Z = 2`, the tables having 4 partitions.
  - What it shows: the cost of a fanout table against the partitioning
    by key, not a gain. A fanout table gains where it gives a scan more
    parallelism than one fragment per key: a query with few base keys,
    each with many rows, scans each key in `Z` fragments, on up to `Z`
    LDM threads, instead of in one. TPC-H has no such query: a key has
    few rows (1 to 7 lineitems per order, 4 suppliers per part), and a
    join over many orders reaches every fragment through its many keys
    in both layouts. So a join by key reads `Z` fragments per key
    where the partitioning by key reads 1, and gains nothing for it.
    What F1 to F5 gain is the pruning itself: before them a
    join into a fanout table read every fragment per key, as the
    `lineitem` and `partsupp` of an older `.load_tpch`, partitioned by
    the whole primary key, still do (Q3, Q10, Q18 and Q21 took 12 to
    24 % longer on that layout at scale factor 0.2).
  - `.bench_tpch skew` (2026-12-02, `8a508bdbbbc`, `3cd71faa616`) is
    the case a fanout table is for, the one that motivated it: hundreds
    of rows among thousands of one key, wanted in milliseconds. It copies
    `customer` into `customer_nation`, keyed by `(c_nationkey,
    c_custkey)` (6000 customers per nation at scale factor 1, of which
    `c_mktsegment = 'BUILDING' AND c_acctbal > 5000.00` keeps about
    550), creates it again in each layout (`key`: `PARTITION BY KEY
    (c_nationkey)`; `zN`: `PARTITION_HASH=1:1:N`; `pk`: the whole
    primary key) and runs on RonSQL and MySQL a scan of one nation
    (`scan_agg`, `scan_rows`) and a join from one supplier, by its
    primary key, to the customers of its nation (`join_agg`,
    `join_rows`), with the speedup against `key`.
  - Result, scale factor 0.2 (1229 customers in nation 0, 107 kept), 4
    partitions, 100 requests: a scan of one nation took 480 to 590 us
    in `key`, 340 to 370 us in `z2` (1.4 to 1.6x) and 260 to 280 us in
    `z4` and `pk` (1.8 to 2.3x), alike on both engines: about 190 us
    plus 0.24 us per row of the nation in one fragment. `z4` and `pk`
    read the same 4 fragments here; with more partitions than `Z`, `pk`
    reads fragments without rows of the nation too. The joins gained
    1.2 to 1.3x on RonSQL and 1.5 to 2.1x on MySQL, which reads the
    supplier as a constant and runs the single-table scan.
  - The first runs found two faults, neither in F1 to F5:
    - `customer_nation` had the columns of `customer` in their order.
      NDB orders the primary key by column position, so `c_custkey` was
      its base key: a nation sat in one fragment in `z4`
      (`ndb_select_all --rowid`), and no scan on `c_nationkey` was
      pruned. `3cd71faa616` puts `c_nationkey` first; `bdc8dfdadd9`
      and `d4d086e88d8` make `CREATE TABLE` refuse such a table
      (`partition_hash_fanout_plan.md`, validation).
    - A RonSQL join root that binds the whole primary key, or the base
      key of a fanout table, scanned every fragment: NdbQuery checked a
      root for pruning only for a bound from `setBound()` (mysqld's),
      not for one of the query definition (RonSQL's). The join `frags`
      were 5, 6, 8 and 8 for `key`, `z2`, `z4` and `pk`: 4 of supplier
      and 1, 2, 4 and 4 of `customer_nation`. `ff4d0ce960b` fixes it,
      for tables without fanout too (no TPC-H query has such a root);
      `ronsql_join_prune` counts the fragment scans. The join numbers
      above are from before the fix.
  - After `ff4d0ce960b` (2026-12-02, same setup): the join `frags` are
    2, 3, 5 and 5, and every RonSQL join took 40 to 60 us less (key
    `join_agg` 638 us, `join_rows` 687 us); the scans did not change.
    The RonSQL joins still gain little: 0.93 to 0.96x in `z2`, 1.18 to
    1.22x in `z4` and `pk`, where MySQL, which does not push this
    join, gains 1.5 to 2.0x. The cause is the parallelism of the child
    scan in DBSPJ: without the API asking for it (`SFP_PARALLEL`,
    `NdbQueryOperation::setMaxParallelism()`, which neither RonSQL nor
    mysqld does for a child) and without row statistics, which a
    request has not gathered before its first round,
    `scanFrag_parallelism` starts `MIN(m_rootFragCnt, fragments)`
    fragments, 1 under a root pruned to one fragment. The first round
    reads one fragment of the interval, and the others follow in a
    second round: `z2` reads its two fragments one after the other,
    `z4` one and then three.
  - After `4c816af61d1` (2026-12-02, same setup): a child scan pruned
    to a fanout interval starts, without statistics, at least the
    fragments of one interval. The `frags` stay 2, 3, 5 and 5. The
    RonSQL joins gain 1.27x (`join_agg`) and 1.45x (`join_rows`) in
    `z2`, and 1.59x and 1.47x in `z4`. `pk` reads the same 4 fragments
    as `z4` but is not a fanout table: its child scan is not pruned and
    keeps the old rule, one fragment and then three, and it stays at
    1.19x and 1.24x (`z4` 390 and 498 us, `pk` 522 and 589 us). Still
    open: the RonSQL joins trail MySQL in `z4` (390 and 498 us against
    338 and 373 us) although the RonSQL scans are faster (263 us
    against 347 us), and `join_rows` gains nothing from `z2` to `z4`
    (504 and 498 us) while `join_agg` does (490 and 390 us).
  - Where `join_rows` in `z4` spends its time (2026-12-02, closed):
    one batch per request (`SCAN_BATCHES_RETURNED` 1.0), all fragment
    scans local. RonSQL's phases (`x-ronsql-phases`) put about 47 us
    outside RonSQL, 64 us in `drain` (27 us more than the scan's for
    the same rows) and the rest in `firstbatch`. `SPJ_TRACE_TIME`, with
    the per tree node timeline of `1d8f9d76c8e`, splits `firstbatch`
    (418 us in that run): about 57 us in DBTC, the transport and RDRS,
    13 us for DBSPJ to take the request, 27 us for the supplier root
    and 318 us for the customer child, whose 4 fragments complete
    about 190 to 320 us after DBSPJ sent them. The child's fragment
    scans are slower than the plain scan's of the same fragments, and
    on this cluster (`NumCPUs=4`: 4 threads per data node for all
    work) the 4 fragments of `z4` do not run at once, which is why
    `join_rows` gains nothing from `z2` to `z4` here. Not pursued
    further: the next suspect is the cost of each fragment scan in
    DBLQH (the JIT program cache among others), outside this plan.

## 10. Follow-ups (decided 2026-12-02)

- **Next:** pruning on equality in the detail-key columns. A query that
  binds the base key and the detail key, the whole partitioning key,
  reads the one fragment of that hash instead of the interval.
- **Not done:** fanout pruning in the MySQL optimizer's costing. No
  optimizer changes for fanout tables.
- **Kept as notes, not now:**
  - `PARTITION_HASH` on fully replicated tables.
  - A child scan that is not pruned, under a root of one fragment (a
    lookup, or a scan pruned to one fragment), still starts one
    fragment in its first round (`scanFrag_parallelism`,
    `MIN(m_rootFragCnt, ...)`): the `pk` layout's 1.2x in F7.
