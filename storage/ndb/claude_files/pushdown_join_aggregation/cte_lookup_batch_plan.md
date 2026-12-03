# Batched CTE lookups per owner node (CTE_LOOKUP_BATCH_REQ)

**Status: IMPLEMENTED and tested (2026-12-03; results recorded in
08ae782fe59, measurements in §10).** Design
approved 2026-12-03 with the proposals of §8 (gate 26.10.1; 64 keys per
signal, no slicing in v1; batched LEFT leaves keep T_BUFFER_ROW), except
that, at the implementation's approval, CTE lookups in CTE bodies were
moved to a later step: v1 batches main-query aggregation leaves only,
and not those under or after a CTE scan (§9.3). §9 describes the
implementation and where it departs from the design.

The "Batch CTE_LOOKUPs per owner node" candidate of `next_steps.md`
("Reduce Fixed Overhead for Small-Range CTE Queries"). Line numbers
below are from `713b9cb023e`.

## 1. The problem

A join to a grouped CTE probes the CTE once per parent row, with a
signal chain to the node that owns the group. When the probe feeds an
aggregation (the CTE lookup is the aggregation leaf, or feeds a CTE's
aggregation), each parent row costs:

| Case | Signals | Where |
|------|---------|-------|
| hit, INNER or LEFT | CTE_LOOKUP_REQ, CTE_LOOKUP_CONF | DBSPJ → owner DBLQH/DBQLQH → DBSPJ |
| LEFT miss | CTE_LOOKUP_REQ, CTE_LOOKUP_REF(1263), JOIN_AGG_NULL_ROW_REQ, JOIN_AGG_NULL_ROW_CONF | the NULL row goes to an LDM of DBSPJ's own node |
| INNER miss | CTE_LOOKUP_REQ, CTE_LOOKUP_REF(1263) | |

- **DBSPJ, per probe:**
  - `cte_lookup_send` (DbspjMain.cpp:7197) expands the key and hashes it with `cte_lookup_hash_key` (:7115).
  - It builds the key section and duplicates or expands the AttrInfo section.
  - It sends the request and raises three outstanding counters.
- **DBSPJ, per reply:**
  - `cte_lookup_countReplies` (:6966) lowers the counters.
  - `checkBatchComplete` runs, and congestion may resume.
  - Each root batch waits for every reply (`handleJoinAggNextBatch`, :4170).
- **DBLQH, per probe:**
  - `execCTE_LOOKUP_REQ` (DblqhMain.cpp:22935) → `cteLookupReqImpl` (:23069).
  - `lookupGroup` (:23329), then `runCteFilter`, then `cteLookupAggFeed` (:22362).
  - That calls `feedCteLinkedRow` (:22290), and one CONF goes back per probe.

Measured on 2026-12-03 at TPC-H scale factor 0.2: `customer LEFT JOIN`
a CTE of order counts per customer (30,000 customers, 20,000 hits,
10,000 misses) cost about 59 ms more than grouping the CTE alone,
about 2 µs per customer (`ronsql_cli_benchmarks.md`, "Q13"). That is
20,000 × 2 + 10,000 × 4 = 80,000 signals for 30,000 rows.

## 2. The idea

1. **Collect keys per owner.** For an aggregation-feeding CTE lookup, DBSPJ collects the keys of a parent batch per owner node.
2. **Send one request per batch.** It sends one CTE_LOOKUP_BATCH_REQ per owner per at most 64 keys, rather than one CTE_LOOKUP_REQ per row.
3. **Probe at the owner.** The owner probes every key and feeds the hits into the aggregation exactly as today.
4. **Handle LEFT misses at the owner.** For a LEFT JOIN, the owner builds the NULL-extended row of each miss itself and feeds it into the same aggregation.
5. **Answer once.** It answers with one CTE_LOOKUP_CONF per batch.

A miss then costs no signal at all, and a hit costs 1/64 of a round
trip.

Feeding the NULL rows at the owner instead of on DBSPJ's node does not
change the result. Every node's partial aggregation is merged at the
end, as for the hits, which already go to the owner's state today.

## 3. Scope

**Batched (v1):** CTE lookup tree nodes that meet all of these:
- They feed an aggregation: `joinAggStateKey != RNIL`. That means the main query's aggregation leaf. (A lookup inside a CTE body that feeds that CTE is the same on the owner, but stays per row in v1: a later step.)
- The CTE is grouped, so the owner is the key's hash.
- The join is INNER or LEFT without OUTER_CHAIN.
- Single-leaf and multi-leaf aggregation are both covered.
- With or without per-row AttrInfo, which carries parent linked columns and filters.

**Unchanged, per row:**
- **Row-returning lookups.** Their rows go to the API one by one with a correlation.
- **OUTER_CHAIN and ANTI.**
- **Single-row, LIMIT, single-group and scalar CTEs.** These have a constant owner and the G2 row cache.
- **NULL keys.** They are injected inline today, with no probe.
- **Queries whose owner nodes are older than the gate.**

## 4. Protocol

### 4.1 CTE_LOOKUP_BATCH_REQ (new, GSN 987)

**Fixed part, 7 words:**
- `senderRef`
- `senderData`: the TreeNode.i
- `aggStateKey`: the source CTE's state
- `joinAggStateKey`: the target aggregation state and leaf index, encoded as today
- `flags`: `LEFT` 0x1, `SHARED_ATTRINFO` 0x2, `PER_KEY_ATTRINFO` 0x4
- `numKeys`
- `numResultCols`

**Sections:**
- **0, keys:** `numKeys` entries of `[keyLenBytes, key words]`.
- **1, AttrInfo:**
  - with `SHARED_ATTRINFO`, one AttrInfo that all keys share, which is today's duplicated `m_send.m_attrInfoPtrI`;
  - with `PER_KEY_ATTRINFO` (the node has T_ATTRINFO_CONSTRUCTED), `numKeys` entries of `[lenWords, AttrInfo words]`;
  - absent when the aggregation needs neither, as on today's agg path (DbspjMain.cpp:7789-7792).
- **2, LEFT only:** the `2 × numResultCols` type words that `sendJoinAggNullRow` (:11425) writes from `m_virtTypeInfo`. The owner's NULL entries are then the ones DBSPJ writes today.

**Limits:**
- At most 64 keys and about 8,000 words per signal, well under the 32 KB send limit.
- One key alone (at most 1,023 words) always fits.
- The owner calls `assembleFragments` as CTE_LOOKUP_REQ does.

**Reply:** the existing CTE_LOOKUP_CONF / CTE_LOOKUP_REF, one per batch.
- A batch never answers 1263.
- Any error is a REF and aborts the request, as any non-1263 REF does today (:8020-8027).
- No new GSN is needed for the reply.

### 4.2 The owner (DBLQH and DBQLQH, `execCTE_LOOKUP_BATCH_REQ`)

1. **Checks, once per batch:** the source CTE is READY (else REF 1264), the target state exists, and the source is not the target (1269).
2. **Per key:**
   - **Probe:** `lookupGroup`, then `runCteFilter` with that key's AttrInfo.
   - **Hit:** `feedCteLinkedRow`, unchanged.
   - **Miss, or the filter rejects:**
     - LEFT: a new `feedCteNullRow` builds the linked buffer and calls `processNullExtendedRow` on the target interpreter with the leaf program. The buffer is the parent region of the key's AttrInfo (step 1 of `buildCteLinkedBuffer`, :22088) followed by `numResultCols` NULL entries with the section-2 type words.
     - INNER: nothing.
3. **One CONF** at the end. On an error, one REF, and the rest of the batch is skipped.
4. **Signal run time:** 64 keys cost about 20-60 µs per signal. v1 has no CONTINUEB slicing; if signal times show it is needed, slice by keys with the section kept.
5. **Error inserts:** mirrors of 5131 and 5141, which hold one lookup or every lookup, apply to the batch request. A new insert caps a batch at 2 keys, so that one parent batch needs several signals per owner.

### 4.3 DBSPJ

1. **Build.** A CTE lookup tree node batches when it is in scope (§3) and every node in the CTE owner list has a version of at least the gate (§4.4). Otherwise the whole request takes the per-row path.
2. **Per parent row.** `cte_lookup_parent_row` / `cte_lookup_send` expand the key and choose the owner as today. For a batching node they then append the key (and the per-key AttrInfo) to the open buffer of that owner node instead of sending.
   - The buffers are a section i-value and a key count per owner node in the tree node's `m_cteLookup_data`.
   - **Opening a buffer** raises the request, node and `m_nodeOutstanding[owner]` counters by one. Completion therefore cannot fire before the flush (`handleTreeNodeComplete`, `handleJoinAggNextBatch`).
3. **Flush.**
   - When a buffer reaches the cap.
   - For every open buffer, in a new `parent_batch_complete` hook for CTE lookups, set up through T_NEED_REPORT_BATCH_COMPLETED as `scanFrag_parent_batch_complete` (:14153) is.
   - The receiver is chosen as today (`get_lqhkeyreq_ref` locally, V_QUERY remotely), so consecutive batches to one owner spread over its threads.
4. **Replies.** `cte_lookup_countReplies` lowers each counter by one per batch.
   - No REF 1263, so `getBufferedRow` and `sendJoinAggNullRow` are not used for a batching node.
   - Its parent rows still keep T_BUFFER_ROW in v1; dropping that is a later memory saving.
5. **Congestion.** The 256-outstanding limit (:298) now counts batches, so it rarely applies. Memory is bounded by the parent batch size times the key size.
6. **Failures and cleanup.**
   - `cte_lookup_execNODE_FAILREP` drains `m_nodeOutstanding[failed]` as today, and releases an unsent buffer for that node.
   - The request's cleanup and abort release all open buffers.
   - A failed append (out of section memory) aborts the request, as a failed send does today.

### 4.4 Version gate and signal scope

- **Gate:** `NDBD_CTE_LOOKUP_BATCH_MIN_VERSION` = 26.10.1, the version being developed, like RONDB-1167's existence join gate (`ndb_version.h.in:1456`). It is checked by DBSPJ against every CTE owner node.
- **GSN:** 987, with `MAX_GSN` raised and an entry in `SignalNames.cpp`.
- **Scope:** CTE_LOOKUP_BATCH_REQ is `NDB_SCOPE_REMOTE_EXCEPT_DEBUG`, as CTE_LOOKUP_REQ is (`SignalScopes.hpp:165`), to be confirmed with the signal-scope audit.

## 5. Expected gain

- **Signals:** for the Q13 shape, 80,000 become a few hundred: one request and one reply per owner per 64 keys of a parent batch.
- **What remains per key:**
  - in DBSPJ, expanding and hashing the key and appending it;
  - in the owner, the probe and the aggregation feed.
- **Estimate:** the 59 ms falls to 15-25 ms. This is an estimate; the benchmarks settle it.
- **Clusters with more data nodes** gain more, since most probes cross nodes there.

## 6. Tests

1. **Block test** in `testCteNdbApiOuterJoin` (or `testCteNdbApi`) on two or more data nodes:
   - INNER and LEFT CTE lookups as the aggregation leaf, with hits and misses;
   - a parent column in the GROUP BY, for the per-key AttrInfo;
   - a multi-leaf aggregation;
   - the 2-key cap error insert, for several flushes per parent batch.
2. **MTR, a new data-driven family in `ronsql_cte`, ×5 topologies, compared with MySQL:**
   - LEFT and INNER CTE joins over thousands of parent rows, so that the joins span several root batches;
   - misses with and without a parent column in the GROUP BY;
   - a CTE lookup inside a CTE body;
   - the cap error insert.
3. **Regression:**
   - every `ronsql_cte*` suite (×5);
   - `cte_outer_join`;
   - `ronsql_large_cte`;
   - `ndb_push_agg`, `ndb_push_agg_dist`, `ronsql_jit`, `ronsql_cte_jit`;
   - testCteNdbApi, testCteNdbApiOuterJoin, testCteDbtc.
4. **Benchmarks, before and after:**
   - the Q13 shape through `RONSQL`: `WITH c_orders AS (...) SELECT c_orders.c_count, COUNT(*) FROM customer AS c LEFT JOIN c_orders ON c_orders.ck = c.c_custkey GROUP BY c_orders.c_count;`
   - `.bench_ronsql tpch_q13`, `tpch_q22`;
   - the `fs_*` queries with CTE joins.

## 7. Phases

- **P0 (read only): check the owner's NULL row against today's.**
  - The parent region of a key's AttrInfo must equal what `sendJoinAggNullRow` expands from `m_attrParamPattern` (`addTableMeta`, `nullNodes`). With that, the owner's NULL row is the same as today's.
  - When the node has no per-row AttrInfo, the parent region must be empty in both.
  - If they differ, DBSPJ sends each key's NULL-row parent region in the batch instead.
- **P1, wire:** the GSN, signal data, scope, gate and `SignalNames`.
- **P2, DBLQH:** the handler, `feedCteNullRow` and the error inserts.
- **P3, DBSPJ:** the buffers, the flush hook, the counters, the cleanup.
- **P4, tests.**
- **P5, benchmarks:** this doc, `next_steps.md` and the CLAUDE.md index.

## 8. Questions for the maintainer

1. Is 26.10.1 the right gate version?
2. Is 64 keys per signal, without slicing in v1, acceptable?
3. Should v1 include CTE lookups inside CTE bodies (feeding a CTE's aggregation)? The proposal included them, since the owner path is the same; at the implementation's approval (2026-12-03) they were moved to a later step, and `cte_lookup_plan_batching` leaves a lookup with an enclosing CTE (`m_cteId != RNIL`) per row.
4. Should T_BUFFER_ROW stay on batched LEFT leaves in v1? The proposal keeps it and drops it later.

## 9. Implementation (2026-12-03)

### 9.1 P0: the owner's NULL row is today's

The owner builds the NULL row of a miss from the key's AttrInfo, so it
equals today's row only if the parent region of that AttrInfo is what
`sendJoinAggNullRow` expands for the `CTE_LOOKUP_REF(1263)` arm. It is:

- **Hit:** `buildCteLinkedBuffer` step 1 copies the AttrInfo's
  subroutine region after its paramLen word, which `cte_lookup_send`
  filled with `expand(m_attrParamPattern, rowRef, hasNull,
  addTableMeta = true)` (`parentLevelAdjust` 0, `nullNodes` 0).
- **Miss today:** `execCTE_LOOKUP_REF` calls `sendJoinAggNullRow` with
  the direct parent's buffered row (`getBufferedRow(parent, corr >>
  16)`), `parentLevelAdjust` 0 and `nullNodes` = the lookup's own node.
  `expand` consults `nullNodes` only when `parentLevelAdjust > 0` (the
  P_ATTRINFO arm) and `appendFromParent` only when `levels <
  parentLevelAdjust`, so with 0 it is the same expansion as at the
  send.
- **Same row:** `startNextNodes` hands `cte_lookup_parent_row` the
  direct parent's row (`getBufferedRow` when the parent is not the
  executing predecessor), the REF arm the same buffered row; `P_PARENT`
  walks the same ancestor maps; buffered rows do not change before
  `cleanupBatch`, which needs the reply first.
- **No per-row AttrInfo:** `m_attrParamPattern` is filled only for
  `NI_ATTR_LINKED`, which also sets `T_ATTRINFO_CONSTRUCTED`; without
  it both regions are empty (a shared filter AttrInfo has an empty
  subroutine region), and both rows are the `numResultCols` NULL entries
  only.
- **NULL entries:** `[m_virtTypeInfo[2i]][m_virtTypeInfo[2i+1]][AH(i,0)]`
  in both; DBSPJ sends the type words in the batch.
- **Where `nullNodes` matters:** only `propagateNullToAggLeaf`
  (`parentLevelAdjust > 0`, an unmatched outer-joined ancestor), which
  stays in DBSPJ: no parent row reaches a batched lookup then.

So no fallback was needed: a batch carries no per-key NULL-row region.
What does change, by design: the NULL row goes into the owner's target
state (as the hits always did) instead of the state on DBSPJ's node, and
it is resolved by the target key rather than by the
JOIN_AGG_NULL_ROW_REQ identity word.

### 9.2 Files and functions

- `include/kernel/GlobalSignalNumbers.h`, `SignalNames.cpp`:
  `GSN_CTE_LOOKUP_BATCH_REQ` 987, `MAX_GSN` 987.
- `include/kernel/signaldata/CteLookup.hpp`: `CteLookupBatchReq` (8
  words, see 9.3), flags `LEFT_JOIN_FLAG` / `SHARED_ATTRINFO_FLAG` /
  `PER_KEY_ATTRINFO_FLAG`, `MaxKeys` 64, `MaxSectionWords` 7000,
  `nullTypeSectionNum(flags)`, `BatchCorrelation`.
- `include/kernel/signaldata/SignalScopes.hpp`: the GSN is
  `NDB_SCOPE_REMOTE_EXCEPT_DEBUG`. Audit (gsn-signal-scope-audit): sent
  by DBSPJ (`cte_lookup_flush`, data node, local or remote) and by DBLQH
  to itself (`sendSignalWithDelay`, error inserts 5131 / 5141); no API
  or MGM sender, no older versions: Remote. The debug exception is kept
  as for CTE_LOOKUP_REQ, so that a raw-signal block test can drive the
  malformed-request REFs.
- `include/ndb_version.h.in`: `NDBD_CTE_LOOKUP_BATCH_MIN_VERSION` =
  26.10.1, `ndbd_support_cte_lookup_batch`.
- `src/kernel/blocks/trpman.cpp`: `distribute_signal` routes the GSN
  sent to V_QUERY as CTE_LOOKUP_REQ (without it the receiver drops the
  signal as TE_INVALID_SIGNAL).
- DBLQH (`Dblqh.hpp`, `DblqhInit.cpp`, `DblqhMain.cpp`):
  `execCTE_LOOKUP_BATCH_REQ` registered for DBLQH and DBQLQH;
  `cteLookupBatchReqImpl`; `feedCteNullRow`. Shared with the single
  probe (whose behaviour is unchanged): `normalizeCteLookupKey`,
  `lookupCteGroup` (checkKey + lookupGroup + stored key length),
  `appendCteParentLinked` (step 1 of `buildCteLinkedBuffer`, now a
  call), `cteLookupHeldByErrorInsert` (5131 / 5141, now for both
  GSNs); `runCteFilter` and `feedCteLinkedRow` as they were.
- DBSPJ (`Dbspj.hpp`, `DbspjMain.cpp`): `CteLookupData` gains
  `m_batching`, `m_batchOpen` and per-owner key / AttrInfo section
  i-values and key counts (a `static_assert` checks that the union does
  not grow: about 2.2 KB against CteScanData's 2.4 KB);
  `cte_lookup_plan_batching` (called in `execSCAN_FRAGREQ` once the CTE
  flags are applied), `cte_lookup_batch_flags`, `cte_lookup_cte_grouped`,
  `cte_lookup_append`, `cte_lookup_flush`, `cte_lookup_flush_all`,
  `cte_lookup_release_batch`, `cte_lookup_parent_batch_complete` (the
  new `m_parent_batch_complete` of `g_CteLookupOpInfo`). Factored out of
  `cte_lookup_send`: `cte_lookup_join_agg_key`,
  `cte_lookup_expand_attrinfo`. Batch replies in `execCTE_LOOKUP_CONF`
  / `execCTE_LOOKUP_REF`; open buffers in `cte_lookup_abort`,
  `cte_lookup_execNODE_FAILREP`, `cte_lookup_cleanup`.
- `ERROR_codes.txt`: 5131 / 5141 also hold the batch; new DBSPJ 17543.
- Tests: `block_unit_test/testCteNdbApiOuterJoin.cpp` Tests 8-10 (and
  the comment of `ndb_push_agg/t/testCteNdbApiOuterJoin.test`);
  `ronsql_cte/include/body_cte_batch.inc` (cb-1..cb-11) and
  `body_cte_batch_cap.inc` (cbc-1..cbc-3, under 17543) with the
  `ronsql_cte_dd_cte_batch[_cap].test` wrappers in `ronsql_cte`,
  `_ng1r3`, `_ng2r2`, `_ng2r3`, `_ng4r2`, and a `ronsql_cte_jit` mirror
  of `ronsql_cte_dd_cte_batch` only; empty `.result` files.

### 9.3 Deviations from the design

1. **8 fixed words, not 7:** `routeRef` (the DBTC coordinator) is in
   the request, as in CTE_LOOKUP_REQ, for `joinAggCoordinatorDown`
   before DBLQH touches the CTE state.
2. **Cap 7,000 section words, not about 8,000:** the request is one
   unfragmented signal, also to V_QUERY; 7,000 keeps it under
   MAX_SIZE_SINGLE_SIGNAL (7,400). A key whose entry (key, per-key
   AttrInfo) does not fit in a batch on its own is probed alone with
   CTE_LOOKUP_REQ; the batching node keeps the single-probe paths
   (REF 1263, NULL row, T_BUFFER_ROW) for that.
3. **The NULL-row type section is the last section:** section 1 when
   the batch has no AttrInfo, else 2 (`nullTypeSectionNum`), rather than
   an empty section 1.
4. **Batch replies are marked:** CONF and REF of a batch carry
   `correlation == BatchCorrelation` (0xFFFF0000, whose halves differ,
   while a probe's correlation repeats the parent row id in both
   halves), so DBSPJ retires one count and never takes a batch REF for
   a miss.
5. **Scope, more conservative:** a lookup batches only when none of its
   predecessors is a CTE scan (or any other node type than fragment
   scan, lookup and CTE lookup). A CTE scan sets its completed bit only
   at the end of the whole scan (`cte_scan_checkComplete`), so the
   parent-batch-complete hook would come once per scan, and the open
   buffers would hold the first batch forever. Lookups under a `scanCte`
   root or after one stay per row.
6. **Congestion:** when the request reaches `MildlyCongestedLimit`
   (128) outstanding after an append, the node flushes all its open
   buffers. Open buffers drain only by their flush, and a suspended
   parent does not report its batch complete, so without this the
   buffers of many owner nodes could keep the request above the resume
   threshold.
7. **Scalar CTEs** are recognized at send time from the CTE's state on
   DBSPJ's node (`n_gb_cols() == 0`), as `cte_lookup_send` already does
   for routing; their probes stay per row. The other constant-owner
   CTEs (single-row, LIMIT, single-group) are excluded at planning.
8. **Error inserts:** 5131 and 5141 hold the batch request too (no
   mirrors); the 2-key cap is DBSPJ 17543 (while set).
9. **Malformed batches** are answered with a REF
   (`ZCTE_LOOKUP_ATTRINFO_MALFORMED`, `ZJOIN_AGG_INVALID_SECTION_COUNT`,
   `ZATTRINFO_TOO_LARGE`, `ZJOIN_AGG_OP_COUNT_MISMATCH`) after a
   validation walk over all entries before the first feed; no violation
   is reported to QMGR, as for CTE_LOOKUP_REQ. A request shorter than
   its fixed part is dropped (no sender to answer).
10. **Multi-leaf block test:** no existing block test has a CTE lookup
    as one leaf of a multi-leaf aggregation, so Tests 8-10 do not cover
    it; the owner resolves the leaf as `cteLookupAggFeed` does.

### 9.4 Open points

- A NULL row of a LEFT miss that runs out of query memory fails with
  1870 (`ZJOIN_AGG_ALLOC_MEM_FAILED`, as JOIN_AGG_NULL_ROW_REQ does), a
  hit with OutOfQueryMemory (as today).
- No counter shows whether a query batched; Test 10 and cbc-* only show
  that the results do not change with 2-key batches.
- The JIT mirror results (`ndb_push_agg_jit/testCteNdbApiOuterJoin`,
  `ronsql_cte_jit/ronsql_cte_dd_cte_batch`) record a fallback delta that
  the new programs may change.

## 10. Measurements (2026-12-03, `prod_build`, TPC-H scale factor 0.2)

Built and run on the maintainer's laptop (four data nodes). The test
results are not reported yet; these are the first timings.

| Statement | Before | After | Note |
|-----------|--------|-------|------|
| `customer LEFT JOIN` a CTE of order counts, grouped by the count (the Q13 rewrite before 713b9cb023e), 30,000 customers, 20,000 hits | 124.4 ms (`.bench_tpch` average) | about 76 ms (single requests through the CLI) | the LIKE fast path (d42ea9a989f) accounts for about 8 ms of the difference, batching for about 40 ms |
| `.bench_ronsql tpch_q13` (same join, scalar aggregates, no LIKE) | not measured | 55.5 ms | |
| `.bench_ronsql offline_fs_multi` (two CTE joins on the customer key) | not measured | 121 ms (MySQL 1,020 ms) | only the leaf batches in v1, see below |

- **Per probe:** before batching the probes cost about 2 µs per customer
  (about 59 ms for 30,000: the join form minus the CTE-only form). After
  batching they cost about 0.6 µs. What is left is the per-key work in
  DBSPJ (expanding and hashing the key) and at the owner (probe and
  feed).
- **`offline_fs_multi`:** its EXPLAIN chains the two CTE lookups,
  `customer → order_stats → recent_stats`, and only `recent_stats` is the
  aggregation leaf. `order_stats` is a middle node whose row goes back to
  DBSPJ, so it still probes per row in v1; that accounts for an estimated
  35-40 ms of the 121 ms. Batching such middle lookups is the next step,
  `cte_lookup_batch_intermediate_plan.md` (design approved 2026-12-03).
  With it (11250a065b4, 8cbbc5a7dd8) the query takes 63 ms; see that
  document's §5.
- **No effect expected** on the `.bench_tpch` forms of Q13 and Q22: none
  of them probes a CTE per row (Q13's derived table and its rewrite are
  CTE scans, Q22 is a NOT EXISTS anti-join on orders). `.bench_ronsql
  tpch_q22` joins a CTE with `IS NULL`, an anti-join, which v1 does not
  batch.

