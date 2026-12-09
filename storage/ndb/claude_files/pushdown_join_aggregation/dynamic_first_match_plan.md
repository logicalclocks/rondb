# Dynamic first match for the existence join

Status: plan approved 2026-12-09 (e8ed8198bdd). DFM-1 implemented the
same day (dd24dd80fc9), built and tested: all tests passed (section 10).
Q22 measured (section 11): 8 threads 144 → 179/s (+24%), 1 thread
12.13 → 10.36 ms. The switch is per query: the
RonSQL hint `DYN_FIRST_MATCH = 0|1`, the RDRS default
`RonSQL.DynamicFirstMatch`, and the NDB API option
`NdbQueryOptions::setDynamicFirstMatch` (D5). Branch
`RONDB-1124-dfm`, on top of `RONDB-1124-semi-join` (536a7a5ea35), worktree
`.claude/worktrees/dfm`. Line numbers are as of 536a7a5ea35.

## 1. Goal

The idea comes from Hara Kumar's thesis, "Dynamic First Match: Reducing
Resource Consumption of First Match Queries in MySQL NDB Cluster" (KTH,
2020).

**The problem.** The inner table of a first-match join may not be
partitioned by the join key. DBSPJ then sends each batch of keys to all n
fragments at once. Each fragment stops at its own first match, so a key is
looked up n times, even when the first fragment already found it.

**The idea (thesis chapter 5).** Send the batch in two rounds:
- the first round goes to p fragments;
- the keys found there are removed;
- the second round sends only the rest, to the other n − p fragments.

The cost is counted in index probes, one per key per fragment:

    c(p) = r·p + (1 − f(p))·r·(n − p)

Here r is the number of keys in the batch, and f(p) is the fraction of them
found in the first round.

**How p is chosen.**
- Cost against p has a single minimum (thesis 5.2).
- p is found by divide and conquer over the batches (5.3):
  - start at p = 1;
  - the cost of p = n is known without testing (r·n);
  - test the middle of the range, keep the half with the lower cost, and
    repeat;
  - allow ±1 of exploration once it has settled.
- Each test uses one batch.

**The latency guard (5.4).** DFM stays on as long as the extra latency it
adds is less than the processing time it saves over all fragments in the
second round. Both are estimated from the two round times of each batch.
The thesis uses at most two rounds.

**Thesis results.** On DBT3 Q4, lineitem had default partitioning, so
every order was looked up in every fragment:
- 8 fragments: CPU 635% → 365% (−42.5%); time 3.7 → 4.0 s;
- 16 fragments: CPU 1250% → 685% (−45.2%); time 4.2 → 4.0 s;
- simplified Q4, 24 fragments: 30.5 → 19.3 s; p settled at 8.

The decision-tree half of the thesis was dropped in the thesis itself. DBSPJ
sees only the join key, so it does not apply here either.

**The target here.** TPC-H Q22's NOT EXISTS:
- It runs as the RONDB-1167 existence join through `idx_orders_custkey`.
- orders is partitioned by `o_orderkey`, so every customer key is probed in
  all 4 fragments: about 15.2k probes at scale factor 0.2.
- No other TPC-H query has an unpruned first-match scan on our layout.
  - Q4 and Q21 join lineitem on `l_orderkey`, its partition key, so they
    are pruned.
  - Q16's NOT IN is a primary key lookup.

**Measured** (2026-12-08; release build, scale factor 0.2, 2 data nodes, 4
fragments per table; `.bench_ronsql @file T 100|200`). The floor is Q22
without the NOT EXISTS.

| Statement | 1 thread | 8 threads | Cluster time per query under load |
|---|---|---|---|
| `q22_official` | 81.7/s (12.2 ms) | 142/s | 7.0 ms |
| `q22_floor` | 146/s (6.84 ms) | 287/s | 3.5 ms |

- The anti-join is half of Q22's cost under load: about 28 ms of
  data-node thread time per query, about 1.8 µs per probe.
- At 8 threads the limit is the data nodes. The same REST server handled
  287/s for the floor.

**Expected with p = 1.** These are estimates from the probe counts, not
measured.
- **Probes:** 15.2k → 7.7k (−49%).
  - The customers counted are the third that have no orders. Their keys are
    probed in every fragment whatever happens.
  - Customers with orders have about 15 each, so almost every fragment
    holds one of them.
- **Under load:** 142 → about 190/s (+30%).
- **One thread:** between about −2 ms and +0.5 ms. It depends on whether
  the 4 requests of a query start their first rounds on different
  fragments (D4).

## 2. How the existence leaf runs today

1. **Ranges are numbered per batch.**
   - `scanFrag_parent_row` gives each parent row's range a number 0, 1,
     2, ... (`m_agg_range_cnt`), not its correlation id
     (`DbspjMain.cpp:15665`).
   - `scanFrag_fixupBound` writes that number into bits 4-15 of the
     range's first word.
   - The parent correlations are kept in range order in
     `m_agg_range_corrs`.
2. **Every fragment gets the same keys.** The scan is not pruned, so the
   key section lives on the first `ScanFragHandle` and is sent to every
   fragment (`scanFrag_send`). Each SCAN_FRAGREQ carries:
   - the OuterJoinAgg word: the range count `m_agg_range_cnt` and the
     existence flag (`DbspjMain.cpp:16868`, `:16906`; `existenceLeaf` at
     `:16487`).
3. **DBLQH tracks matches per range number.**
   - It takes the range number from each range header
     (`DblqhMain.cpp:28921`).
   - It ends a range at its first row (`:29630`) and sets that bit in a
     bitmask sized by the range count (`:29729`).
   - It attaches the bitmask to the SCAN_FRAGCONF that closes the fragment
     (`:31819`), always, even when no bit is set.
4. **DBSPJ merges the bitmasks.** `mergeAggMatchBitmask` (`:12586`) ORs
   them:
   - the first fragment of a batch copies its bitmask (`m_agg_num_ranges`
     == 0);
   - the others are ORed in.
5. **NULL rows go out when the leaf is done.** When all fragments are done,
   `handleAggLeafScanComplete` (`:12660`) sends a JOIN_AGG_NULL_ROW_REQ for
   each unmatched range, then resets `m_agg_num_ranges` for the next batch.

**Fragment rounds.**
- RonSQL asks for parallel scans of every scanned joined table
  (`RonSQLPreparer.cpp:21983`).
- So the leaf has a fixed share (`m_fixedParallelism`,
  `DbspjMain.cpp:14231`). With 4 fragments and a share of at least 4, all
  four start in one round.
- P0 (section 7) checks this.

**Upstream's key reduction.**
- What it does:
  - `T_REDUCE_KEYS` with `removeMatchedKeys` (`:17195`) is upstream's half
    of this idea.
  - When a first-match leaf scan that is not pruned runs its fragments in
    rounds, a later round skips the keys already matched (`:17589`).
- Why the existence leaf doesn't get it today:
  - It is switched off for an aggregation leaf (`:3886`).
  - It finds the parent row of a range by the row id in the range header
    and reads that row's match bit.
  - The rows of an aggregation leaf stay in DBLQH, so no match bit is ever
    set.
  - Its ranges are numbered 0, 1, 2, ..., which are not row ids.

**What is missing:**
- (a) a key reduction that reads the merged bitmask;
- (b) a deliberately small first round;
- (c) the choice of p and the latency guard.

## 3. No protocol change

DBLQH sets the bit of the range number in the range header, in a bitmask
sized by the range count of the OuterJoinAgg word. DBSPJ keeps sending
`m_agg_range_cnt` for the whole batch in round 2 as well. A round-2
fragment therefore:
- gets a subset of the ranges, with their original numbers;
- sets only their bits;
- returns a bitmask of the full size, which ORs into the batch's bitmask as
  before.

The range numbers are sparse but in order, as upstream's reduced keys
always were (they carried correlation ids). `m_agg_range_corrs`,
`handleAggLeafScanComplete` and the NULL rows do not change.

Only DBSPJ changes: DBLQH, DBTUP, the NDB API and RonSQL do not. There is no
version gate. A DBSPJ with DFM sends DBLQH a range scan with fewer ranges,
which every DBLQH version accepts.

## 4. Changes

There are two kernel patches (DFM-1 and DFM-2), then the tests (DFM-3).
After DFM-1, Q22 can be measured without the learning.

### D1 DBSPJ: reduce keys from the merged bitmask (DFM-1)

- **Planning** (`DbspjMain.cpp:3880`): also set `T_REDUCE_KEYS` on an
  existence leaf when all of these hold:
  - `T_AGGREGATE_LEAF` and `T_ANTI_JOIN`;
  - not pruned (neither `T_PRUNE_PATTERN` nor `T_CONST_PRUNE`);
  - `m_fragCount > 1`.

  Do not set `T_BUFFER_MAP | T_BUFFER_MATCH` on the scan ancestor; nothing
  reads its rows. The comment at `:3886` gets the new case.
- **`removeMatchedKeys`:** for `T_AGGREGATE_LEAF`, a range is matched when
  bit `(rangeHead & 0xFFF0) >> 4` of `m_agg_match_bitmask` is set. These
  are the same bits the code calls `rowId` today. The bitmask counts only
  when `m_agg_num_ranges > 0`, that is, when it was merged in this batch;
  otherwise the buffer holds the previous batch's bits, and every key is
  kept.
- **When to reduce:** only when every started fragment has closed, just
  before the next round is sent.
  - An aggregation leaf can answer with SCAN_FRAGCONFs that are not final
    (time slicing).
  - Its bitmask comes only with the closing CONF.
  - The upstream block at `:17589` runs whenever no fragment is
    outstanding, so the aggregation case tests `all_started_completed`
    first. Without that it would copy the key section for nothing.
- **What the existing `T_REDUCE_KEYS` paths already handle:**
  - the full key set is saved in `m_rangePtrISave`;
  - it is restored for a repeated batch (`scanFrag_parent_batch_repeat`,
    `:17157`);
  - it is released per batch (`scanFrag_parent_batch_cleanup`, `:18268`);
  - with no keys left, the fragments not started complete without a
    SCAN_FRAGREQ (`:17602`);
  - out of section memory keeps every key, which is correct, only without
    the saving.
- **Not touched:**
  - an outer-joined aggregation leaf that is not an anti-join (LEFT JOIN
    with aggregation), where every match is aggregated;
  - the semi-join leaf (`T_INNER_JOIN | T_FIRST_MATCH`), which S2 of
    `semi_join_plan.md` keeps pruned to one fragment;
  - mysqld's first-match leaves.

On its own, D1 changes nothing for Q22, because the leaf starts all its
fragments in one round. D2 makes the rounds.

### D2 DBSPJ: a small first round (DFM-1)

- **First round:** in `scanFrag_send(signal, requestPtr, treeNodePtr)`, the
  start of a batch, an existence leaf with `T_REDUCE_KEYS` and DFM on
  starts `min(p, parallelism)` fragments. p comes from D3; in DFM-1 it is
  always 1.
- **Second round:** the continuation in `scanFrag_execSCAN_FRAGCONF`
  (`:17631`) sends it once the first-round fragments close. D1 has removed
  the matched keys by then.
  - For this leaf the continuation always goes on, whatever the statistics
    say, and `scanFrag_parallelism` treats it as `T_SCAN_PARALLEL` when it
    has no share. The later rounds must be sent in the batch: a
    `scanFrag_execSCAN_NEXTREQ` resets `m_agg_range_cnt`, so a round sent
    from there would carry a range count of 0.
  - The rest of the fragments start under the same share as today, so all
    of them at once when the share allows.
  - With a smaller share, round 2 itself runs in rounds, and D1 reduces
    keys between those too.
  - p never exceeds the share.
- **New `ScanFragData` fields:** DFM-1, with p always 1, needs none for the
  rounds; the batch start sets `m_parallelism` to 1. D3 adds the per-batch
  ones (DFM-2):
  - `Uint8 m_dfmRound`: 0 no DFM in this batch, 1 first round, 2 the rest;
  - `Uint16 m_dfmFirstRoundFrags`: p for this batch;
  - `Uint32 m_dfmKeys`: keys sent this batch, the measured cost for D3.

  They are reset in `scanFrag_parent_batch_complete` and
  `scanFrag_execSCAN_NEXTREQ`, like `m_agg_range_cnt`.
- **Abort between the rounds:** the fragments not started are already
  handled (`m_fragCount == m_frags_complete + m_frags_not_started`,
  `:17539`).
- **Node failure in round 2:** the fragment answers SCAN_FRAGREF and the
  request aborts, as it does today.

### D3 DBSPJ: choosing p, the thesis's divide and conquer (DFM-2)

- **Per tree node:** the search state is left, center and right, each a p
  with its measured cost per key.
  - The measured cost of a batch is `m_dfmKeys / r`: the keys sent to all
    fragments in both rounds, divided by the keys in the batch.
  - DBSPJ counts these exactly (`m_keysSent` per fragment), so no model
    of f(p) is needed.
- **Search:**
  - the first batch runs p = 1;
  - the right end, p = n, is known (cost n);
  - then the center is tested, and the search narrows as in thesis 5.3;
  - once settled it keeps the best p, re-testing ±1 as the thesis allows.
- **Short requests:** the state lives in the request's tree node. A request
  with one or two leaf batches runs p = 1 throughout, and Q22 at scale
  factor 0.2 is such a request (about 950 keys a worker). With n = 4, p = 1
  is within about 8% of the best p in all of the thesis's tables (5.2: 416 against
  384, 464 against 448, and the best one for keys with many matches).
- **Larger n:** the search matters there. For Q22 with 16 fragments, the
  thesis's model gives:
  - p = 1 saves 39%;
  - p = 3 saves 52%.

### D4 DBSPJ: the latency guard, and which fragment goes first (DFM-2)

**The guard (thesis 5.4).**
- Measure each batch's two round times, T1 and T2, with `NdbTick` at the
  send and at the last close of each round.
- With one fixed cost L per round and time t per key per fragment:
  - T1 = L + t·r;
  - T2 = L + t·r2, where r2 is the number of keys in round 2;
  - so t = (T1 − T2)/(r − r2).
- DFM adds the latency of round 2, about T2. It saves t·(r − r2)·(n − p)
  of fragment time.
- Keep DFM while T2 < t·(r − r2)·(n − p).
- Otherwise use one full round for the rest of the request, but run a DFM
  batch again every 8th batch to re-measure.
- When r − r2 is too small to estimate t (under 5% of r), count it as no
  saving.

**Which fragment goes first** (not in the thesis).
- `scanFrag_send` takes local fragments first, in list order
  (`:16576`).
- If the tables are read-backup and the 2 data nodes form one node group
  (to be checked in P0), every fragment is local on both nodes. Every request
  of every query would then start round 1 on the same fragment, and that
  fragment gets every key.
- **Proposal:** start the round-1 search at a per-instance rotor
  (`c_dfmRotor++ % m_fragCount`), still local first.
  - This spreads round 1 over the fragments.
  - The 4 requests of a Q22 then each start on a different fragment, and the
    probe time per query falls with the probes.
  - Without it, the fragment that goes first does as many probes as today.
- Query threads may share the scans of one fragment, so how much this
  matters is measured in P1, with a switch for the rotor that DFM-2
  adds (a DUMP for tests only).
- **Note (2026-12-09): the premise does not hold, and the rotor is not
  pursued.** `execDIH_SCAN_TAB_CONF` already offsets each request's
  fragment list by `m_rootFragId × m_rootFragCnt` (`DbspjMain.cpp:15176`),
  so the 4 requests of a Q22 start round 1 on 4 different orders
  fragments. Only the heavy fragments per node stay the same from query to
  query (`null_row_batch_plan.md` §10).

### D5 DBSPJ: switch, statistics, error inserts (DFM-1)

- **The switch, per query** (decided 2026-12-09: a query that does not do
  well with DFM must be able to run without it, chosen per query; a data
  node parameter, written first, was dropped for this):
  - NDB API: `NdbQueryOptions::setDynamicFirstMatch(bool)` on a scan
    operation, off by default. It sets the new bit
    `QN_ScanFragParameters::SFP_DYNAMIC_FIRST_MATCH` (0x100000) in the scan
    parameters.
  - DBSPJ: `scanFrag_build` keeps the bit in `ScanFragData::m_dfmAsked`;
    `appendTreeNode` sets `T_REDUCE_KEYS` on the existence leaf only when
    it is set. Any other scan ignores it.
  - No version gate: a data node that does not know the bit ignores it
    (DBSPJ does not check unknown scan parameter bits) and sends every key
    to every fragment; an API that does not set it gets that too.
  - RonSQL: `emit_child_ops` asks for it on every `JoinOp::ANTI_JOIN` leaf,
    of the main query and of CTE bodies, when the statement has it:
    - the hint `DYN_FIRST_MATCH = 0|1` in the statement head, after
      `PARALLEL_SCANS` and before `WITH`/`SELECT` (`dynamic_first_match_opt`
      in `RonSQLParser.y`; another value is refused with "DYN_FIRST_MATCH
      must be 0 or 1."), main statement only, as the other hints;
    - without the hint, `RonSQLExecParams::dynamic_first_match`, true by
      default (also for `ronsql_cli`);
    - EXPLAIN prints a `DYN_FIRST_MATCH = n (...)` line when the hint is
      given, as for `PARALLEL_SCANS`;
    - the subqueries RonSQL runs as statements of their own get the outer
      statement's setting.
  - RDRS: `RonSQL.DynamicFirstMatch` (bool, default true) sets
    `RonSQLExecParams::dynamic_first_match` on `/ronsql` and on the MySQL
    router path; the hint decides for one statement.
- **DUMP 2651 batch statistics:** the line of every scan adds
  "first match: N batches on one fragment first, K keys removed". DFM-2
  adds the last p.
- **Error inserts** (ERROR_codes.txt, "Next DBSPJ 17547"):
  - 17545 `removeMatchedKeys`, aggregation case: OutOfSectionMemory while
    building the reduced key set. Every key is kept and the result is
    unchanged.
  - 17546 the round-2 `scanFrag_send` of a DFM batch: the SCAN_FRAGREQ is
    refused, as with 17110-17112 (schema version). The request aborts with
    the round-1 fragments closed, with no hang and no leak.

## 5. Tests (DFM-3)

**Block test `testExistenceJoinAgg`.**
- Tests 1-5 already run the existence leaf unpruned:
  - `ej_ord` is partitioned by id;
  - its 6000 customers make two batches (4096 + 1904 ranges).

  With DFM on by default, they cover DFM. A customer with orders in one
  fragment only is a key that round 1 can miss and round 2 must find.
- New tests:
  - **13 DFM off and on give the same result.** Tests 1-5 run without
    and with `setDynamicFirstMatch(true)` on the leaf; each result equals
    MySQL's.
  - **14 every key matched in round 1.** A new table `ej_ord_all` has one
    order per customer in every fragment. The order ids are chosen with
    `Ndb::computeHash` and `Table::getPartitionId` until each fragment has
    one. The result is empty.
    - The DBSPJ range-scan counters (`ndbinfo.counters`,
      LOCAL/REMOTE_RANGE_SCANS_SENT) give the check: the count with DFM off
      minus the count with DFM on equals (n − 1) × the leaf batches, and is
      at least n − 1.
  - **15 no key matched.** A filter that no order passes: the result
    equals test 4's, and the range-scan count is the same with DFM off and
    on.
  - **16 error 17545:** the result equals test 1's.
  - **17 error 17546:** the query fails with the schema-version error, then
    the leak check runs (DBSPJ/DBLQH/DBTC dumps, `JoinAggTestUtil.hpp`).
  - **18 batch boundary:** customers 4096 and up have orders in one
    fragment only, so the second batch must not see the first batch's
    bitmask.

**MTR `ronsql.ronsql_anti_join_dfm`, with a `ronsql_jit` mirror.**
- Tables: `cust` partitioned by id, `ord` partitioned by its id with an
  index on `cust`.
- Cases:
  - mixed: no orders, orders in one fragment, many orders;
  - every customer with an order in every fragment;
  - no matches.
- Each case runs through `ronsql_spj_frag_scans.inc` with
  `DYN_FIRST_MATCH = 1` and `= 0` in the statement: rows equal to mysqld's
  and the fragment scans printed. The second case prints fewer with DFM
  on.
- The hint: EXPLAIN with `DYN_FIRST_MATCH = 0` and `= 1`, and
  `DYN_FIRST_MATCH = 2` refused.

**Before recording:** grep the result files that print fragment scans for
an anti-join (`ronsql_spj_frag_scans.inc`, `body_parallel_scans.inc`
users). Counts can drop where round 1 matches every key, and each change
needs its reason written down.

## 6. Not in v1

- **p from one batch's bitmasks.** Instead of searching over batches, the
  distribution of matches per key could be rebuilt from one batch: round 1
  shows which keys one fragment matched, and round 2 gives the exact match
  count of the rest. f(p) would then be computed for every p. This is worth
  it only when queries are short and fragments many.
- **Memory across requests.** A per-instance cache keyed by index id with
  the last f and p, so that a request with one batch starts from it. Q22's
  requests have one batch.
- **The mysqld path.** The classic `T_REDUCE_KEYS` leaf of a pushed
  first-match semi-join would gain from the same small first round.
  However, the `ndb_join_pushdown*` results print DBSPJ counters that would
  change, so it is a separate step with its own result review.
- **An unpruned EXISTS semi-join.** This means existence decided in DBSPJ
  from the merged bitmask, with one aggregation per matched parent. It
  reuses D1-D4. It is step 3 of the order agreed on 2026-12-08; S2 of
  `semi_join_plan.md` refuses it today.
- **Leaves pruned to a partition hash interval** (`T_PRUNE_INTERVAL`).
  Each key goes to `fanout` fragments, and each fragment has its own range
  list.
- **An index on orders partitioned by `o_custkey`.** It would cut 75% of
  the probes with no extra round, and would also help Q3, but it is a large
  new feature.

## 7. Measurement (the maintainer runs these)

**P0, before any code, on the current build.** This confirms one round per
batch and gives the leaf batches per request.

```
ndb_mgm -e "ALL DUMP 2651 1"
.bench_ronsql @/Users/mikael/mysql_trees/rondb_2610_main/.claude/bench/q22_official.sql 1 1
ndb_mgm -e "ALL DUMP 2651 0"
```

In the data node logs, look at the "aggregated table" line for the orders
index:
- "4 fragments, N at once";
- "rounds";
- "fragment requests".

Also check where the orders fragments are and whether the table is
read-backup, which decides what the rotor of D4 is worth:

```
ndb_desc -d tpch orders -pn
```

**P1, after DFM-1 and again after DFM-2.** `q22_official.sql` runs with
DFM (the RDRS default), `q22_dfm_off.sql` is the same statement with
`DYN_FIRST_MATCH = 0`:

```
.bench_ronsql @/Users/mikael/mysql_trees/rondb_2610_main/.claude/bench/q22_dfm_off.sql 1 100
.bench_ronsql @/Users/mikael/mysql_trees/rondb_2610_main/.claude/bench/q22_official.sql 1 100
.bench_ronsql @/Users/mikael/mysql_trees/rondb_2610_main/.claude/bench/q22_dfm_off.sql 8 200
.bench_ronsql @/Users/mikael/mysql_trees/rondb_2610_main/.claude/bench/q22_official.sql 8 200
```

What to expect:
- `q22_floor` stays the reference: 6.84 ms and 287/s.
- Expected: 8 threads about 190/s; 1 thread between 10 and 12.5 ms.
- After DFM-2, the rotor switch against 1 shows what the rotor is worth.
- Q3 and Q4 do not change, since neither has an unpruned existence leaf;
  `q4_official` is the sanity check.

## 8. Verification (the maintainer runs these)

Build the data nodes, the NDB API library, RonSQL and RDRS.

```
ctest -R KeywordsUnitTest                         # the new keyword, from the build dir
./mtr --suite=ndb_push_agg testExistenceJoinAgg
./mtr --suite=ndb_push_agg_jit testExistenceJoinAgg
./mtr --suite=ronsql ronsql_anti_join_dfm ronsql_not_exists_join
./mtr --suite=ronsql_jit ronsql_anti_join_dfm ronsql_not_exists_join
./mtr --suite=ronsql --suite=ronsql_cte           # regression: CTE-body anti-joins too
./mtr --suite=ndb_opt join_pushdown_default       # upstream T_REDUCE_KEYS unchanged
./mtr --suite=ndb_push_agg testSpjMalformed
```

## 9. Watch items

- **The worst case is f = 0.**
  - When nothing matches, every batch costs one fragment's round plus a
    round on the rest, up to twice today's leaf time.
  - The guard limits that to the first batch of a request and every 8th
    after it.
  - A request with one batch always pays it once. Memory across requests
    (section 6) is the fix if P1 shows it.
- **Round 1 is one fragment.** Its r probes run in one thread, about 1.5 ms
  for Q22's 950 keys. With the rotor, the 4 requests run their first rounds
  side by side.
- **CTE bodies.** A NOT EXISTS in a CTE body is an existence leaf with a
  share divided among the bodies (`cteBodyParallelScansShare`). DFM applies
  to it, and the `ronsql_cte` suites are its regression. If one fails, v1
  can be limited to `m_cteId == RNIL`.
- **Statistics.** An existence leaf returns no rows, so `m_recsPrKeyStat`
  samples 0 rows per key whatever the rounds. Batch sizes and parallelism
  of later batches are unchanged.


## 10. DFM-1 (2026-12-09, dd24dd80fc9, built and tested)

D1, D2 with p = 1, and D5 with the switch per query. DFM-2 (D3, D4) and
DFM-3 (the tests of section 5) come after it.

**Tests run, all passed (2026-12-09, debug build on the Mac):**
`KeywordsUnitTest`; `ndb_push_agg.testExistenceJoinAgg` and
`ndb_push_agg_jit.testExistenceJoinAgg`; `ronsql.ronsql_not_exists_join`,
`ronsql_jit.ronsql_not_exists_join`, `ronsql.ronsql_parser_cte`; the
`ronsql` and `ronsql_cte` suites; `ndb_opt.join_pushdown_default`.
- **What ran with DFM:**
  - `ronsql_not_exists_join` ne-1 to ne-7 run through RDRS, where it is on
    by default. Its `ne_ord` is partitioned by `o_id` and joined on
    `o_cust` through an index, so those anti-joins are unpruned and ran
    with DFM, results equal to mysqld's.
  - Customers have 1 to 3 orders, so a batch has keys matched in the first
    fragment and keys only the later round finds.
  - ne-7 (a subquery condition no order passes) sends every key to the
    later round.
- **What ran without it:** `testExistenceJoinAgg` does not set the option,
  so it covered the path with DFM off.
- **Not covered yet** (DFM-3): DFM off against on for the same statement,
  every key matched in the first fragment (the later fragments completed
  without a SCAN_FRAGREQ), the batch boundary at 4096 ranges, error
  inserts 17545 and 17546, the hint itself.

**Files**
- `dbspj/Dbspj.hpp`, `DbspjMain.cpp`:
  - `ScanFragData::m_dfmAsked` from the scan parameters (`scanFrag_build`);
  - `appendTreeNode` sets `T_REDUCE_KEYS` on the existence leaf when asked;
  - `isDynamicFirstMatchLeaf()` (`T_REDUCE_KEYS` with `T_AGGREGATE_LEAF`);
  - `removeMatchedKeys()` reads the match bitmask, with error insert 17545;
  - `scanFrag_parallelism` treats the leaf as parallel;
  - `scanFrag_send` starts a batch on one fragment;
  - error insert 17546 in the later round's send;
  - the reduction in `scanFrag_execSCAN_FRAGCONF` waits for every started
    fragment, and the continuation always goes on for this leaf;
  - statistics `m_statDfmBatches` and `m_statKeysRemoved` in the DUMP 2651
    line.
- `include/kernel/signaldata/QueryTree.hpp`: `SFP_DYNAMIC_FIRST_MATCH`.
- NDB API: `NdbQueryBuilder.hpp/.cpp`, `NdbQueryBuilderImpl.hpp`
  (`setDynamicFirstMatch`, `isDynamicFirstMatch`, the copy constructor),
  `NdbQueryOperation.cpp` (the bit in the scan parameters).
- RonSQL: `Keywords.hpp` and `KeywordsUnitTest.cpp` (`DYN_FIRST_MATCH`, a
  RonSQL extension, 15 characters), `RonSQLParser.y`
  (`dynamic_first_match_opt`), `RonSQLCommon.hpp`
  (`SelectStatement::dynamic_first_match`, -1 unset;
  `RonSQLExecParams::dynamic_first_match`, default true),
  `RonSQLPreparer.hpp/.cpp` (`dynamic_first_match()`, the error message,
  `emit_child_ops`, EXPLAIN, CTE bodies reset the hint, subqueries take
  the outer setting).
- RDRS: `config_structs_def.hpp` (`RonSQL.DynamicFirstMatch`),
  `ronsql_ctrl.cpp` and `main.cc` (the default into the execution
  parameters).
- `ERROR_codes.txt`: 17545, 17546, "Next DBSPJ 17547".

**Deviations from the plan**
- The switch is per query (D5), not DUMP 2653. A data node parameter
  changeable online was written first and dropped the same day for this.
- No per-batch fields for the rounds (D2); they come with D3.
- The continuation always goes on for the leaf, and `scanFrag_parallelism`
  treats it as parallel without a share (D2, the `m_agg_range_cnt` reset in
  `scanFrag_execSCAN_NEXTREQ`).
- A first-round fragment that answers before its end (a SCAN_FRAGCONF
  without done) makes the leaf send the fragments not started at once,
  with every key, as without DFM: that fragment's matches come only when it
  closes, and the batch must not end with fragments not started, because
  `scanFrag_execSCAN_NEXTREQ` resets `m_agg_range_cnt` (the later
  SCAN_FRAGREQs would carry a range count of 0, which DBLQH refuses with
  `ndbrequire`) and `cleanupBatch` can release the keys. DBLQH should not
  answer an existence leaf before its end (RONDB-1167 closes the range
  instead), so this is a guard.

**Not changed, to watch**
- Without DFM, an existence leaf without a parallel share can also start
  its first batch on one fragment (`minParallelism`) and continue through
  `scanFrag_execSCAN_NEXTREQ` if that fragment answers before its end,
  with the same `m_agg_range_cnt` reset. With DFM asked, the guard above
  covers the leaf; without it the path is as before.
- No recorded MTR result prints fragment scans for an anti-join, and
  EXPLAIN prints nothing new without the hint, so no existing result
  should change.
- The RDRS configuration page in rondb-docs needs `RonSQL.DynamicFirstMatch`,
  and the RonSQL page the `DYN_FIRST_MATCH` hint.

## 11. Measured (2026-12-09)

Release build, scale factor 0.2, 2 data nodes, 4 fragments per table,
`.bench_ronsql @file T N` on the official Q22 text. DFM on is the RDRS
default (`q22_official.sql`); off is the same statement with
`DYN_FIRST_MATCH = 0` (`q22_dfm_off.sql`).

| Q22 | 1 thread (100) | 8 threads (200 each) |
|---|---|---|
| DFM off | 12.13 ms avg, p95 15.51 ms (82/s) | 144.1/s, avg 55.2 ms, p95 68.8 ms |
| DFM on | 10.36 ms avg, p95 13.90 ms (96/s) | 178.8/s, avg 44.5 ms, p95 56.8 ms |
| Change | −1.77 ms (−15%) | +24% throughput, −19% latency |

- **The off figures:** they agree with Q22 before DFM: 12.2 ms and
  142/s, measured 2026-12-08.
- **Where the time went** (RonSQL phases at 8 threads, off → on):
  - the main query (`firstbatch`): 38.9 → 29.6 ms (−24%);
  - the AVG statement that runs first (`subquery`): 16.0 → 14.7 ms. It has
    no NOT EXISTS; it waits less for a cluster that is less busy.
- **One thread, DFM on:** the AVG statement takes 3.8 ms and the main
  query 6.4 ms.
- **Cluster time per query under load** (1 / throughput at 8 threads):
  - off 6.94 ms, on 5.59 ms;
  - Q22 without the NOT EXISTS (`q22_floor`, 2026-12-08): 3.48 ms.

  The anti-join thus cost 3.46 ms of cluster time per query off and
  2.11 ms on, 39% less.
- **Against the estimate** (section 1): 8 threads 179/s against about
  190/s (+24% against +30%); 1 thread 10.36 ms, at the good end of the
  10-12.5 ms range. Part of the anti-join's cost does not shrink with the
  probes:
  - one JOIN_AGG_NULL_ROW_REQ for each customer without orders (about
    1.27k a query, unchanged by DFM);
  - the extra round per batch;
  - the copy of the key section in `removeMatchedKeys`.
- **The rotor (D4) is not needed for latency here:** one thread is at the
  good end without it, so the four first rounds of a query did not queue
  on one fragment thread. Its value under load is for DFM-2 to measure.
- **Next lever for Q22:**
  - send the NULL rows of a batch in one signal, as the CTE lookup batches
    do for a LEFT miss;
  - single-threaded, the AVG statement (3.8 of 10.4 ms), which is a full
    scan of customer before the main query starts.

