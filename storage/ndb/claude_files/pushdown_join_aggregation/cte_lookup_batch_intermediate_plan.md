# Batched CTE lookups in the middle of a chain

**Status: IMPLEMENTED and tested (2026-12-03); `offline_fs_multi` 121 → 63
ms (§5).** Design
approved 2026-12-03 with the answers to §8: LEFT middle lookups
(OUTER_CHAIN) are in this step; the gate stays 26.10.1; the rows travel
in the batch's CTE_LOOKUP_CONF. §9 describes the implementation and
where it departs from the design.

Follow-up to `cte_lookup_batch_plan.md`. Its v1 batches a CTE lookup
only when it is the aggregation leaf: the owner feeds the hits into the
aggregation, so nothing comes back but one CONF per batch. This step
batches a CTE lookup in the middle of an aggregation chain, whose row
goes back to DBSPJ to drive the next node. Line numbers below are from
`2efae51fc37`.

## 1. The problem

`offline_fs_multi` (`.bench_ronsql`) joins all of `customer` to two
grouped CTEs on the customer key. RonSQL chains them, and only the last
one is the aggregation leaf:

```
0: [ROOT] TABLE_SCAN customer AS c
1: [INNER] CTE_LOOKUP order_stats   <- c
2: [INNER] CTE_LOOKUP recent_stats  <- order_stats   ** Aggregation leaf **
```

The chain is needed: the aggregation row needs columns from both CTEs,
and an INNER JOIN must drop customers missing from either. Two sibling
leaves would aggregate independently.

- **`recent_stats`** is batched (v1).
- **`order_stats`** still probes once per customer. Each probe costs:
  - **a hit:** CTE_LOOKUP_REQ, a TRANSID_AI with the row back to DBSPJ, and CTE_LOOKUP_CONF;
  - **an INNER miss:** CTE_LOOKUP_REQ and CTE_LOOKUP_REF.
- **Measured** on 2026-12-03 (`prod_build`, scale factor 0.2, 30,000 customers): 121 ms, against 1,020 ms for MySQL.
- **Estimate:** probing 30k customers per row costs about 2 µs each, against about 0.6 µs batched (the Q13 shape went from 124 to about 76 ms). That puts 35-40 ms of the 121 ms in the per-row probes of `order_stats`.

## 2. The idea

1. **The batch request.** DBSPJ batches the keys of the middle lookup per owner node, as in v1. Each key also carries its probe's correlation.
2. **The owner's reply.**
   - For each hit, the owner builds the row it sends to DBSPJ today: `emitCteGroupOutput`, the residual output whose correlation is stamped from that key's correlation.
   - It appends the row to a row section, rather than sending a TRANSID_AI per row.
   - One CTE_LOOKUP_CONF per batch carries that section.
3. **In DBSPJ.** For each row of the section, DBSPJ runs the per-row work of `execTRANSID_AI` (`DbspjMain.cpp:5508`), then counts the batch reply once:
   - mark the scan ancestor matched;
   - buffer the row, or defer it under congestion;
   - `startNextNodes`, which appends to the leaf's batch buffers.

The rows travel inside the reply. So DBSPJ needs no count of rows to expect and no assumption about the order of signals: when the CONF arrives, every row of the batch is in it.

**Alternative not taken:** one TRANSID_AI per hit plus a CONF carrying the number of rows sent, counted as `m_rows_expecting` is for scans. It saves only the request and CONF signals. It also needs a row count per node that copes with rows arriving before their CONF.

## 3. Scope

**Batched in this step:** a CTE lookup that meets all of these:
- it is in the main query, not in a CTE body;
- it is not an aggregation leaf, but has an aggregation leaf below it (an aggregation ancestor);
- its rows go only to DBSPJ, so the final read of its AttrInfo has no FLUSH_AI. That holds for every non-leaf node of an aggregation query (`suppressFlushAI`, `DbspjMain.cpp:18696`);
- INNER, or LEFT with OUTER_CHAIN: a LEFT miss in the middle of a chain emits a NULL-extended row (`cteLookupEmitResult` with no group);
- the CTE is grouped, with no constant owner;
- not under or after a CTE scan, as in v1.

**Unchanged, per row:**
- lookups whose rows go to the API (projection-only queries; their rows carry FLUSH_AI);
- ANTI;
- single-row, LIMIT, single-group and scalar CTEs;
- lookups in CTE bodies, and lookups under or after a CTE scan.

## 4. Protocol

### 4.1 Request

`CTE_LOOKUP_BATCH_REQ` with a new flag `ROWS_TO_SENDER` (0x8).
- **Section 0:** each key entry is `[correlation][keyLenBytes][key words]`.
- **AttrInfo:** shared or per key as in v1. It holds the final read list of the node: the CTE columns its children use, then CORR_FACTOR32.
- **OUTER_CHAIN (0x10):** marks a LEFT middle lookup. Its misses emit a NULL-extended row. The LEFT_JOIN flag of v1 stays for leaves, where the owner feeds the NULL row into the aggregation.

### 4.2 Reply

`CTE_LOOKUP_CONF` with `correlation = BatchCorrelation`, as in v1.
- **Section 0:** `[numRows]` then, per row, `[rowWords][row]`. The row is exactly the data of the TRANSID_AI the owner sends today, after its header.
- **Fragmented when large:** the owner sends the reply with `sendBatchedFragmentedSignal`, as it already sends TRANSID_AI (`DblqhMain.cpp:22479`). DBSPJ's CONF handler calls `assembleFragments`. With 64 keys and rows of about 10 words a section is about 700 words, but wide GROUP BY keys need no special case.
- **Refusal:** a batch never answers 1263, as in v1.

### 4.3 The owner (`cteLookupBatchReqImpl`, `DblqhMain.cpp:23645`)

1. **Checks:** the same once-per-batch checks and section validation as v1, plus the correlation word of each key entry.
2. **Per key:**
   - probe and filter as in v1;
   - on a hit, `emitCteGroupOutput` (`:22519`) with `params.correlation` set to that key's correlation, its output written into a per-batch row buffer instead of being sent;
   - on a miss: with OUTER_CHAIN, the NULL-extended row (no group); otherwise nothing.
3. **Defensive check:** a FLUSH_AI in the read list (rows meant for the API) refuses the batch with a REF. DBSPJ never sends one.
4. **Signal run time:** stays within v1's budget. Building a row costs about what a feed costs.

### 4.4 DBSPJ

1. **Decision.** `cte_lookup_plan_batching` admits a middle lookup under the conditions of §3.
   - It keeps `T_EXPECT_TRANSID_AI` (the node's own reads).
   - It is not an aggregation leaf, so `cte_lookup_join_agg_key` is RNIL.
2. **Append.** The parent row's probe correlation (`m_send.m_correlation`, set by `cte_lookup_parent_row`, `:7065`) goes before each key.
3. **Counting.** A batch of a middle lookup holds one outstanding count, as in v1. Per-row probes count 2 (CONF + TRANSID_AI); a batch counts only its reply.
4. **Reply** (`execCTE_LOOKUP_CONF`, `:8455`, batch with rows):
   - `assembleFragments`;
   - for each row, copy it into `m_buffer1` and run the per-row part of `execTRANSID_AI`, factored out into a helper both call;
   - after the last row, count the batch reply.

   Rows first, then the count: if the node completed first, its child's parent-batch hook would fire before the child had seen these rows.
5. **The leaf below** appends its keys while the middle node's rows are processed. Its hook fires once the middle node completes, after its last batch reply, as in v1.
6. **Abort, node failure and cleanup** are as in v1. A batch reply that arrives during abort is drained without running its rows.

### 4.5 Version gate

The new flag and the rows in the reply are new protocol.
- If 26.10.1 is still unreleased when this lands, the v1 gate (`NDBD_CTE_LOOKUP_BATCH_MIN_VERSION`, 26.10.1) covers it.
- If 26.10.1 has been released by then, a new gate is needed for middle-of-chain batching.

## 5. Expected gain

- **Signals:** a hit saves 3 (REQ, TRANSID_AI, CONF) and an INNER miss saves 2 (REQ, REF), down to 2 signals per batch of up to 64 keys.
- **What remains per key:** DBSPJ's per-row work (buffering, starting the child) and the owner's probe and row build.
- **Estimate:** `offline_fs_multi` from about 121 to about 80-85 ms. `fs_freshness` (two CTEs, a key range) gains in proportion to its range.
- **Measured** (2026-12-03, `prod_build`, scale factor 0.2, the maintainer's laptop with four data nodes): `offline_fs_multi` 63 ms, against 121 ms with only the leaf batched and 1,020 ms for MySQL.
- **Above the estimate:** the gain is 58 ms, while the estimate counted only the middle's own probes, at a leaf probe's cost (about 2 µs). A middle probe also cost a TRANSID_AI and DBSPJ's per-row handling, and the leaf's batches now fill from replies of up to 64 rows. Neither part is measured separately.

## 6. Tests

1. **Block test**, testCteNdbApiOuterJoin or testCteNdbApi: a root scan, then CTE1 in the middle, then CTE2 as the leaf, on two or more data nodes:
   - INNER middle with hits and misses;
   - LEFT middle with OUTER_CHAIN NULL rows;
   - a parent column in a filter of the middle lookup, for per-key AttrInfo;
   - the 17543 two-key cap.
2. **MTR**, new cases in `body_cte_batch.inc` (×5 topologies plus the JIT mirror), compared with MySQL:
   - the `offline_fs_multi` shape (two grouped CTEs on the entity key, over thousands of parent rows);
   - a LEFT middle CTE, and a LEFT middle with an INNER leaf;
   - a middle CTE whose GROUP BY key is wide (VARCHAR), so the reply needs fragmentation;
   - the cap error insert.
3. **Regression:** as in v1 (`cte_lookup_batch_plan.md` §6), plus `ronsql_cte_outer_join` for the OUTER_CHAIN rows.
4. **Benchmarks, before and after:** `.bench_ronsql offline_fs_multi` (121 ms on 2026-12-03) and `fs_freshness`.

## 7. Phases

- **P0 (read only):**
  - the residual output of `emitCteGroupOutput` for a middle lookup of an aggregation query is the whole row DBSPJ receives, with no FLUSH_AI parts;
  - the per-row part of `execTRANSID_AI` can be factored out without changing its behaviour;
  - the OUTER_CHAIN miss row carries the key's correlation.
- **P1, wire:** the flags, key entries with a correlation, the rows section in the CONF, and fragmentation.
- **P2, DBLQH:** rows mode in the batch handler.
- **P3, DBSPJ:** the decision, appending correlations, the row helper and the reply with rows.
- **P4, tests.**
- **P5, benchmarks and docs.**

## 8. Questions for the maintainer

1. Should LEFT middle lookups (OUTER_CHAIN NULL rows) be in this step? Proposed yes, as the owner side is the same call with no group.
2. Should the gate stay 26.10.1 if that version is still unreleased when this lands?
3. Is the rows-in-the-reply design acceptable, rather than per-row TRANSID_AI with a counted CONF (§2)?

## 9. Implementation (2026-12-03; built and tested, see §9.5)

### 9.1 P0: the three checks hold

1. **The residual output is the whole row.** The final read of a main-query
   CTE lookup that is not an aggregation leaf has no FLUSH_AI:
   - The NDB API sets NI_AGGREGATE on every main-query operation of an
     aggregating query (`NdbQueryBuilder.cpp`, `hasMainAggLeaves`), and
     parseDA handles NI_AGGREGATE (sets RT_AGGREGATE) before the AttrInfo
     part of the same node. So `suppressFlushAI` holds when the node's
     AttrInfo is built.
   - With `suppressFlushAI` the PI_ATTR_LIST (the API's virtual columns
     plus CORR_FACTOR64) is dropped, T_USER_PROJECTION stays clear, and no
     FLUSH_AI is added (one is added only after a kept PI_ATTR_LIST).
     `readListHasFlushAI` refuses one in the NI_LINKED_ATTR list.
   - The final read is therefore the NI_LINKED_ATTR columns and a
     CORR_FACTOR32 (or the CORR_FACTOR32 alone: INNER / FIRST_MATCH /
     `cteAggOuterIntermediate`). There is no initial read (the 5-word
     header DBSPJ writes has initReadLen 0), and the API always sends
     PI_ATTR_INTERPRET for a CTE lookup, so the AttrInfo is always
     interpreted.
   - `emitCteGroupOutput` then never flushes. Its residual output, which
     `cteLookupEmitResult` sends to DBSPJ with `sendTransIdAIRow`, is the
     whole row: exactly the data `execTRANSID_AI` gets after the header.
   - The planning test is the direct consequence: RT_AGGREGATE, not
     T_AGGREGATE_LEAF, and T_USER_PROJECTION clear. DBLQH checks again
     (no FLUSH_AI and no CORR_FACTOR64 in any final read of the batch).
2. **The per-row part factors out unchanged.** `handleReceivedRow` is the
   code of `execTRANSID_AI` from `buildRowHeader` to `startNextNodes`,
   moved as it was. It touches:
   - the row in `m_buffer1` (the caller's), and a stack row header;
   - `buildRowHeader` and `getCorrelationData` (requires the last column
     to be a CORR_FACTOR32 of one word);
   - the matched bits of the scan ancestors (RT_MULTI_SCAN /
     RT_AGG_ANCESTOR_MATCH, `getBufferedRow`);
   - the congestion test (T_CHK_CONGESTION and `m_outstanding >=
     HighlyCongestedLimit`), `storeRow` (T_BUFFER_ANY or congested) with
     error inserts 17120 / 17121 / 17122, and the deferral
     (`m_deferred.m_correlations`, `m_suspended_tree_nodes`);
   - `startNextNodes`.
   It does not count the signal (`m_countSignal`) and does not handle the
   node's completion: both stay in `execTRANSID_AI`, in the same order
   (count, row, completion, `checkBatchComplete`). The only textual change:
   17122 takes the sender from an argument, which `execTRANSID_AI` reads
   right after the count, as the old code read it after the count.
3. **The OUTER_CHAIN miss row carries the probe's correlation.**
   `cteLookupEmitResult` with no group calls `emitCteGroupOutput` with
   `params.correlation = req.correlation`; every GROUP BY and aggregate
   column is a NULL entry, the CORR_FACTOR32 holds the correlation. The
   batch passes the key entry's correlation in the same field. A filter
   reject is a miss under OUTER_CHAIN in both.

### 9.2 Files and functions

- `include/kernel/signaldata/CteLookup.hpp`: `CteLookupBatchReq`
  `ROWS_TO_SENDER_FLAG` 0x8, `OUTER_CHAIN_FLAG` 0x10, `KNOWN_FLAGS`,
  `keyEntryCorrWords(flags)`; the key entry and reply layout documented on
  `CteLookupBatchReq` and `CteLookupConf` (section 0 of a rows reply).
- `include/ndb_version.h.in`: comment only, the 26.10.1 gate covers it.
- DBLQH (`Dblqh.hpp`, `DblqhMain.cpp`): `cteLookupBatchReqImpl` takes the
  new flags (no target state with ROWS_TO_SENDER), the correlation word of
  each key entry, and builds the rows; new `cteBatchRowsAttrInfoValid`
  (refuses FLUSH_AI / CORR_FACTOR64, run in the validation walk for the
  shared AttrInfo and for each per-key one) and `appendCteBatchRow`
  (`emitCteGroupOutput` into `cevictBuffer`, appended as `[rowWords][row]`
  to a segmented section before the next key's filter uses
  `cevictBuffer`). The CONF goes with `sendBatchedFragmentedSignal`.
- DBSPJ (`Dbspj.hpp`, `DbspjInit.cpp`, `DbspjMain.cpp`):
  - `CteLookupData::m_batchRows`, set by `cte_lookup_plan_batching` for a
    middle lookup (§3; the checks shared with leaves are now one block);
  - `cte_lookup_batch_flags`: ROWS_TO_SENDER, OUTER_CHAIN for an outer
    join, a SHARED AttrInfo whenever the node has one and no per-key one;
  - `cte_lookup_append`: `[correlation][keyLenBytes][key]` entries, the
    correlation from `m_send.m_correlation`;
  - `handleReceivedRow` (the per-row part of `execTRANSID_AI`);
  - `execCTE_LOOKUP_CONF`: `assembleFragments`, the CONF copied out of
    the signal (the rows send signals with it), the rows of a rows batch
    first (`cte_lookup_batch_rows`), then the one count;
  - `cte_lookup_batch_rows`, `cte_lookup_row_well_formed`;
  - `execSIGNAL_DROPPED_REP`: a dropped CTE_LOOKUP_CONF (see 9.3);
  - `Dbspj::getParam`: a larger FragmentInfoPool (see 9.3).
- `ERROR_codes.txt`: 17543 covers middle batches too.
- Tests:
  - `block_unit_test/testCteNdbApiOuterJoin.cpp` Tests 11-13: the chain
    `oj_bt_parent -> cte0 (middle) -> cte1 (leaf)`; INNER and LEFT
    middle, an INNER leaf on `p.cls` (always hits) and a LEFT leaf on
    `p.ref` (misses with the middle); Test 12 with a filter on the middle
    (`m.grp <> p.cls`, `read_linked_column_to_reg` + `branch_eq`, so every
    key has its own AttrInfo); Test 13 both under 17543. Expected results
    computed from the data. Comment of
    `ndb_push_agg/t/testCteNdbApiOuterJoin.test`.
  - `ronsql_cte/include/body_cte_batch.inc` cb-12..cb-17 (the
    `offline_fs_multi` shape; INNER/INNER, LEFT/LEFT, LEFT/INNER,
    INNER/LEFT over lineitem; a wide VARCHAR key on a local table `cbw`)
    and `body_cte_batch_cap.inc` cbc-4, cbc-5. The ×5 wrappers and the
    `ronsql_cte_jit` mirror source these files unchanged. Result files are
    recorded in 08ae782fe59.

### 9.3 Deviations from the design, and additions

1. **CORR_FACTOR64 refused as well as FLUSH_AI.** Both belong to rows for
   the API. The batch request does not carry `m_rootResultData`, which a
   CORR_FACTOR64 needs; DBSPJ never puts one in a middle node's read list
   (the API's PI_ATTR_LIST, its only source, is suppressed).
2. **More refusals in DBLQH** (REF 1265, a malformed batch):
   ROWS_TO_SENDER with LEFT_JOIN, with a joinAggStateKey, or without an
   AttrInfo; OUTER_CHAIN without ROWS_TO_SENDER; a row of 0 words (the
   single probe would leave DBSPJ waiting for a TRANSID_AI). A rows
   section that cannot grow answers DbspjErr::OutOfSectionMemory (20006),
   a row over ZATTR_BUFFER_SIZE 1266, as a single probe does.
3. **DBSPJ's FragmentInfoPool is raised** (not in the design). The
   default pool holds 10 trains in assembly per block instance; a train
   that finds it full is dropped silently (`assembleFragmentsSlow`), its
   batch is never answered and the query hangs. In debug builds
   (VM_TRACE) fragments are 120 words, so nearly every batch reply of
   more than about 180 words is fragmented, from every owner thread.
   `Dbspj::getParam` sizes the pool as `(MAX_NDB_NODES - 1) * 8 + 10`
   (1162 entries of 28 bytes, about 32 KB per DBSPJ instance), as DBLQH
   and DBTC size theirs.
4. **A dropped CTE_LOOKUP_CONF is handled** (not in the design).
   `execSIGNAL_DROPPED_REP` (out of long-signal memory on receipt, also
   of a fragment train) retires the reply's count as the CONF would and
   aborts with OutOfSectionMemory. Before, it fell to the default
   handler, which stops the node (NDBD_EXIT_OUT_OF_LONG_SIGNAL_MEMORY);
   the G2b cache CONF with a section had the same gap.
5. **Validation of the reply in DBSPJ**, two passes: the framing first
   (`numRows <= MaxKeys`, each `rowWords` at least 2, at most
   `m_buffer1`, inside the section, the section filled exactly), before
   any row runs; then each row's columns as it is copied
   (`cte_lookup_row_well_formed`: inside the row, at most
   MAX_ATTRIBUTES_IN_TABLE + 1, the last a one-word CORR_FACTOR32, which
   `buildRowHeader` and `getCorrelationData` require). Malformed: the
   request is aborted with InvalidRequest (20002), no violation report to
   QMGR (as v1). A row's correlation is trusted as a TRANSID_AI's is
   (`getBufferedRow` of the scan ancestor).
6. **Congestion sees one more outstanding.** The rows of a batch run while
   the batch's count is still held, so the `HighlyCongestedLimit` test of
   `handleReceivedRow` counts one more than for a TRANSID_AI, which is
   counted before its row. The rows of a batch can be deferred as
   TRANSID_AI rows are; `maybeResumeCongestedNodes` runs after the count.
7. **Completion:** `execCTE_LOOKUP_CONF` does not call
   `handleAggAncestorComplete` when a batch completes the node, as for
   v1's CONF; for a main-query CTE lookup it returns at once (the
   outer-chain exclusion), so this is the per-row behaviour.

### 9.4 Open points and risks

- Whether RonSQL accepts cb-17 (main GROUP BY on the middle CTE's
  VARCHAR(1000) column, which `programAggregator` handles as a non-leaf
  CTE GROUP BY column) is not verified; it is what makes the middle's rows
  wide enough to fragment in release builds (64 keys × ~236 words; the
  request cap of 7000 words gives ~30 keys per batch, ~7000 words of rows,
  over the 5760-word threshold).
- FragmentInfoPool: 8 sender threads per node is a heuristic.
- Open buffers of two batching nodes (middle and leaf) hold up to two
  counts per owner node; above about 64 owner nodes they could keep a
  suspended request over MildlyCongestedLimit (the v1 risk, doubled).
- `fs_freshness` not run; `offline_fs_multi` is measured (§5).

### 9.5 First runs (2026-12-03)

- **cb-12 failed with 20002 (`InvalidRequest`)** at the first middle-batched
  reply. `SectionReader::step()` returns false when it lands exactly on the
  end of the section, so the framing check in `cte_lookup_batch_rows`
  refused the last row of every reply with rows; the row pass skipped the
  count with `ndbrequire(reader.step(1))`, which would have stopped the node
  on a reply with no rows. Fixed in 8cbbc5a7dd8.
- **`ronsql.ronsql_mirror_check`:** `ronsql_cte_dd_cte_batch_cap` arms DBSPJ
  error insert 17543 and clears it with `ALL ERROR 0`, so it has no JIT
  mirror; the exclude line was added in 97baf31b5ad. The JIT mirror's result
  is generated by `ronsql_mirrors.pl --write`, not recorded.
- After the fix the batch families passed on the five topologies and the
  JIT mirror; results in 08ae782fe59.
