# Fanout tables in pushed joins: fragment pruning

Status: APPROVED 2026-11-28 (decisions in §6). Phase F0 is next; nothing
is implemented yet.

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
  `scanFrag_prepare` :12888) and `T_PRUNE_PATTERN` (per parent row,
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
3. **`T_CONST_PRUNE` + interval** (`scanFrag_prepare`): `fragCount = z`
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
   without ranges as complete (worklog: to confirm). Fanout handles with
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
  inside CTE bodies like everywhere else.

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
| F7 | Benchmark: entity star, `z` = 1/2/4/8/16, fragments scanned and latency per query | F5 |

Each phase is one commit or a few, and each needs your approval before it
moves from its worktree into the branch.

## 5. Tests

How to count fragments: the DBSPJ counters in `ndbinfo.counters` (range
scans received/sent, pruned range scans; names to confirm in F0) and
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
