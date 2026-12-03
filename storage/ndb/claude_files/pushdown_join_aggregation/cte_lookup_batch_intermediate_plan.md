# Batched CTE lookups in the middle of a chain

**Status: DESIGN approved 2026-12-03 with the answers to §8: LEFT middle
lookups (OUTER_CHAIN) are in this step; the gate stays 26.10.1; the
rows travel in the batch's CTE_LOOKUP_CONF. Not yet implemented.**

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
