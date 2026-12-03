# Batched CTE lookups per owner node (CTE_LOOKUP_BATCH_REQ)

**Status: DESIGN approved 2026-12-03 with the four proposals of §8
(gate 26.10.1; 64 keys per signal, no slicing in v1; CTE lookups in
CTE bodies included; batched LEFT leaves keep T_BUFFER_ROW). Not yet
implemented.**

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
- They feed an aggregation: `joinAggStateKey != RNIL`. That means the main query's aggregation leaf, or a lookup inside a CTE body that feeds that CTE.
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
3. Should v1 include CTE lookups inside CTE bodies (feeding a CTE's aggregation)? The proposal includes them, since the owner path is the same.
4. Should T_BUFFER_ROW stay on batched LEFT leaves in v1? The proposal keeps it and drops it later.
