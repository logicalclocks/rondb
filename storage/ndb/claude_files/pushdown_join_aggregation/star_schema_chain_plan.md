# Star and snowflake schemas in RonSQL aggregation (TPC-H Q9)

Status: PLAN, 2026-11-27. Phase 1a is committed (2026-11-27) and its
tests are recorded (`23fbf1853b1`, 2026-11-30). The phases after it are on
hold: the maintainer decided not to change the handling of star schemas
for now. Decided 2026-11-27:
DBSPJ keeps executing stars as it does today; no parallel dimension group
(§4.1).

Phase 2(a), an index scan below lookups, was reopened on 2026-12-09 by
the maintainer's decision, for every aggregating query, and is done
(§5a); its tests are in §8 and passed in the maintainer's runs of that
day. At the first run the block test passed, and in RonSQL the INNER
cases and the LEFT scan as last table gave MySQL's rows. Two shapes did
not (§5a):

- a LEFT scan in the middle. Two faults in DBSPJ, neither of them Phase
  2(a)'s, both fixed the same day (§5a). The first, a NULL where a
  matched lookup's value belongs, applies to a LEFT lookup in the middle
  too (confirmed on TPC-H data); fixed in `Dbspj::appendFromParent` and
  `handleAggAncestorComplete`, and the block test passes for a LEFT
  lookup in the middle. The second: a LEFT scan in the middle that takes
  more than one batch got NULL-extended rows too many; fixed in
  `Dbspj::cleanupBatch`, and the block test passes for it. A LEFT scan
  in the middle moves.
- any scan in a statement that joins a CTE. The fault is DBSPJ's and has
  nothing to do with chaining: an aggregating main query with a CTE got
  the parallel execution plan, in which an INNER CTE lookup beside the
  path to the aggregation removes no row (§5a). Fixed in
  `Dbspj::buildExecPlan`; `spj_cte_lookup_beside_chain.test` gave the
  wrong figures before and passes with it. The precaution that kept
  scans unmoved in such a statement was lifted after that (sa-17, which
  passes).

This replaces the F-fanout item in `cte_fix_plan.md` ("Deferred feature
work") and the "Next phase: F-fanout and TPC-H Q9" item in
`ronsql_exec_fixes_handoff.md` §4.4. It is a different design from
`star_schema_plan.md` (RONDB-1044); §3 explains why.

## 1. The problem

A pushed join aggregation has exactly one aggregating table, the
aggregation leaf. RonSQL makes the last table of the FROM list the leaf
(`QueryPlanner::plan`, `agg_leaf_idx = num_ops - 1`). The leaf reads columns
of other tables only as linked projections. The NDB API can serialize a
linked projection only when the source is a tree ancestor of the leaf
(`NdbQueryBuilder.cpp` `appendLinkedOperand`). RonSQL checks this with
`linked_source_is_leaf_ancestor` and otherwise refuses the query at
prepare time with HTTP 400.

`QueryPlanner::plan` gives every table its key source as its tree parent.
In a star schema every dimension takes its key from the fact table, so the
dimensions become siblings:

```
lineitem (scan, root)
  ├── part      key l_partkey        filter p_name LIKE '%green%'
  ├── orders    key l_orderkey       o_orderyear  -> GROUP BY
  ├── supplier  key l_suppkey
  │     └── nation  key s_nationkey  n_name -> GROUP BY   ** leaf **
  └── partsupp  key l_partkey, l_suppkey   ps_supplycost -> SUM
```

TPC-H Q9 (`ronsqltpch/handler_test.go`, skipped: "next phase: F-fanout")
needs `o_orderyear` and `ps_supplycost` at the leaf `nation`, but `orders`
and `partsupp` are not its ancestors. RonSQL refuses it.

So the joins have to be built so that the last table has every column the
aggregation needs among its ancestors: the star has to become a chain.

### 1.1 Tables off the leaf's path (to probe)

A table that the aggregation does not read may stay off the leaf's ancestor
path, and the guard lets the query through. Whether the aggregation still
sees that table's filtering and its row count depends on when DBSPJ runs it
(§4.1). The leaf aggregates in DBTUP as soon as its own row is read,
FLUSH_AI is suppressed for non-leaf nodes of an aggregate request, and
`validateAggregateFlags` (DbspjMain.cpp:2675) does not check that every
node is the leaf or one of its ancestors.

- **INNER lookups: probably correct today.** DBSPJ runs every INNER lookup
  of a scan query in one sequence, in declaration order, and a miss stops
  the sequence for that row. The leaf is the last op, so a lookup off the
  path runs before it, and its miss keeps the leaf from aggregating that
  row. For example (sa-6):

  ```sql
  SELECT o.o_orderstatus, COUNT(*)
  FROM lineitem AS l
  JOIN part AS p ON p.p_partkey = l.l_partkey
  JOIN orders AS o ON o.o_orderkey = l.l_orderkey
  WHERE p.p_size < 10
  GROUP BY o.o_orderstatus;
  ```

  Without the chain, `part` is a sibling of the leaf `orders`, but it runs
  before `orders`, so the `p_size` filter holds. (The first version of this
  plan suspected it was lost; the execution plan says it is not.)
- **Scans off the path: suspected wrong.** The planner appends all INNER
  lookups first, the leaf included when it is a lookup, and the scan
  branches after them (`planSequentialExec` step 1). A lookup leaf then
  aggregates before an INNER scan sibling has filtered the row. When the
  leaf is a scan itself, DBSPJ holds it back until the sibling scan's
  matches are known (`TN_RESUME_NODE`), so the filter holds, but it
  resumes once per parent row: a sibling with N rows per parent row should
  multiply the aggregates N times and does not. A LEFT scan sibling has the
  same multiplicity problem.

Both are unverified. The probes in Phase 1b check them before anything is
changed. ANTI ops are CTE-only (Phase K) and use their own feed
suppression in DBLQH, so they are not part of this.

## 2. What already exists

- **Kernel and NDB API:** the chained form works today.
  `block_unit_test/bench_q9_ndbapi.cpp` runs Q9 as the chain
  `lineitem → part → orders → supplier → partsupp → nation`. Each lookup
  gets `setParent(previous)` and takes its key from `lineitem` (the
  grandparent) or from `supplier`. `nation` is the aggregation leaf, with
  five linked projections taken from four ancestors. `bench_q9_dbtc` runs
  the same tree with raw signals. No kernel or NDB API work is needed for
  lookup chains.
- **Planner:** `QueryPlanner::plan` already chains sibling CTE_LOOKUPs
  (`QueryPlanner.cpp:505-531`). The key source (`parent_op_idx`) stays on
  the join parent and the tree parent (`tree_parent_op_idx`) becomes the
  previous CTE_LOOKUP.
- **Emit:** `emit_child_ops` calls `setParent(opDefs[tree_parent_op_idx])`
  whenever the tree parent differs from the key parent
  (`RonSQLPreparer.cpp:18197`). Every key links from its own key source
  (per-key parent sources, `non_aggregate_phase_6.md` 6b).
- **EXPLAIN:** the join plan prints `<- tree parent` on every child, and
  the Key line prints the key source. A chain is visible without any
  change.

So Phase 1 is RonSQL only: put the tree parents into a chain, and emit
plus the NDB API do the rest.

## 3. Why not the RONDB-1044 multi-leaf design

`star_schema_plan.md` gives every branch its own aggregation program, and
the programs share one group table. That computes one aggregate per
branch, which is not SQL for a join. SQL aggregates the join product: an
INNER branch with no match removes the row for every aggregate, and a
branch with N rows multiplies the others N times. The multi-leaf machinery
stays what RonSQL uses it for today: merged select-list subqueries
(`leafAggs`, `num_agg_leaves > 0`), where per-branch aggregates are the
intended semantics. DBSPJ also requires every multi-leaf leaf to have the
same parent (DbspjMain.cpp:2770), so chaining must not run when
`num_agg_leaves > 0`.

## 4. Why a chain gives the same result

Op `i` takes its keys only from its key sources, and every key source is
declared before `i`. In a chain in declaration order every earlier op is an
ancestor of `i`, so every key source is too. For each combination of rows
of the ops above it, `i` returns the same matches it would return under its
key source: they depend only on the key-source row. The join product is
therefore unchanged, with two exceptions:

- **An INNER op** that gets new descendants removes a combination when it
  has no match. The original tree removes that combination too. Same
  result.
- **A LEFT OUTER or ANTI op** must not get new descendants. When a LEFT op
  misses, SPJ NULL-extends it and does not run its children. An INNER
  child that hung there only because of the chain would then not run, and
  without nest metadata RonSQL cannot express `R LEFT (B) INNER (C)`. Such
  an op may still move under INNER ops itself (for each combination it
  matches or is NULL-extended, as before). Only an op keyed from it may sit
  below it, and such an op is its descendant anyway.

How many rows an op returns does not matter for correctness. It matters
for cost: an op below a scan with N rows per parent runs N times, which the
product needs anyway. With only lookups (at most one row per parent row),
every op runs at most once per root row, as in the star.

The cost does not change either. DBSPJ runs the INNER lookups of a scan
query in one sequence whatever the tree looks like (§4.1), so the chain
changes which rows the leaf can read, not the order of the lookups or how
many there are. A filtering lookup early in the sequence (Q9's `part`)
removes the work of every lookup after it. `bench_q9_ndbapi` measures this
exact chain against MySQL.

**Join order is the user's.** RonSQL keeps the FROM order, and the I.16
CTE root rewrite stays the only exception (`cte_finish_index_hints.md`).
The chain follows declaration order, so the user decides which lookup
filters first and which table is last, that is, which one aggregates.
Reordering is a later, separate decision (Phase 5).

### 4.1 The execution order is DBSPJ's and stays as it is

DBSPJ keeps the join tree and the execution order apart. The tree decides
which ancestor rows an op can read through linked values. The execution
order (`m_next_nodes`) is built by `Dbspj::buildExecPlan`
(DbspjMain.cpp:3099):

- A request with a scan root, which every pushed aggregation has, gets
  `planSequentialExec` (:3260): the INNER lookups in one sequence in
  declaration order, then one INNER scan branch (planned the same way,
  recursively), then the non-INNER branches in parallel. A miss stops the
  sequence for that row. Lookups go before scans, even scans declared
  earlier, since a lookup miss saves a scan.
- `planParallelExec`, which runs the tree as given with siblings in
  parallel, is used only for lookup-rooted requests and for multi-leaf
  aggregation (RONDB-1044).
- `startNextNodes` (:6452) starts the next op for each row. When that op's
  tree parent is not the op that ran before it, it finds the parent row by
  correlation id; lookup rows share the correlation id of their scan
  ancestor.
- RonSQL marks INNER joins with `MatchNonNull` (`RonSQLPreparer.cpp:18200`),
  so its INNER ops get `T_INNER_JOIN` and this plan.

So the star `l → {p, o, s, ps}`, `s → n` already runs as
`l → p → o → s → ps → n`. The chain changes which rows `n` can read and
nothing in the execution.

**Not planned: a parallel dimension group.** A schedule of fact table,
then the dimensions in parallel, then the leaf (three round trips per row
instead of six for Q9) was considered and is not pursued for now
(decision 2026-11-27). It would be a version-gated protocol change in
DBSPJ, the NDB API and RonSQL:

- run the dimensions in parallel and hold the leaf back until all of them
  have answered. The `TN_EXEC_WAIT` / `TN_RESUME_NODE` / `T_BUFFER_MATCH`
  machinery (:3492) does this today only for scans between a node and its
  scan ancestor, and it works per batch, not per row;
- linked values from an op that is not an ancestor, found by correlation id
  (so lookups only), in the key and attribute patterns, in NdbQueryBuilder
  and in the aggregation's linked projections.

It sends every dimension lookup for every fact row, where the sequence
stops at the first miss. With Q9's `p_name LIKE '%green%'` keeping about 5%
of the rows, that is about 4 lookups per lineitem against about 1.2. It
shortens the latency of a batch only when few rows are in flight, and the
job-buffer congestion control (`T_CHK_CONGESTION`) caps outstanding
lookups under load. If it comes back: measure first, with a debug-only
switch forcing `planParallelExec` for a single-leaf aggregation over a
star whose dimensions all match (the results are identical, and the time
difference is the most it could gain), and consider the hybrid form:
filtering dimensions in sequence, then the others in parallel, then the
leaf.

## 5. Phase 1a: chain lookups for aggregation (committed, recorded)

New `QueryPlanner::chainForAggregation(JoinPlan&)`, called from
`RonSQLPreparer::load_join` after `promote_left_to_inner_for_where` (so
match types are final) and before `assign_child_index_bounds` and the
linked-projection registration. It runs only when the main query has a
pushed aggregation (`m_is_aggregate_query`, so pass-through joins keep
their star, which the API joins itself) and no merged select-list
subqueries (`!m_has_select_subqueries`).

The algorithm, in declaration order:

```
tail = root
for each op i after the root:
  if tree_parent(i) == tail:              // already below the chain's end
    tail = i; continue
  if i is not a PK_LOOKUP / UNIQUE_LOOKUP: continue           (stays put)
  if some key source of i is not tail or a tree ancestor of tail:
    continue                                                   (stays put)
  for every op a from tail up to, but not including, i's deepest key
  source (the new ancestors of i):
    if a is not an INNER PK_LOOKUP / UNIQUE_LOOKUP: stays put
  tree_parent(i) = tail; tail = i
```

- Only real-table lookups move, and only below INNER real-table lookups.
  Scans, CTE ops, LEFT and ANTI ops never become new ancestors in Phase 1.
- A LEFT OUTER lookup may move. It then becomes the tail, and only ops
  keyed from it can follow it.
- `parent_op_idx` and `key_parent_op_idx[]` do not change, so every key
  still links from its own source, and the Phase 2 linked-column type check
  (`QueryPlanner.cpp:456`) still sees the same pairs.
- The leaf stays the last op. When every op joined the chain, every op is
  the leaf's ancestor.
- Ops that stay put keep the behaviour they have today. If the aggregation
  reads them, `linked_source_is_leaf_ancestor` refuses the query as before.

For Q9 as written in `handler_test.go` this gives the `bench_q9_ndbapi`
tree exactly: `l → p → o → s → ps → n`. A snowflake works the same way:
`nation` keyed from `supplier` either follows `supplier` directly or moves
below the lookups between them.

Nothing else changes: the tree-node count, the 32-node budget, emit (it
already calls `setParent`) and EXPLAIN (it already prints the tree
parent). `MAX_LINKED_PROJS` (16, a RonSQL limit) caps how many columns a
wide star can bring to the leaf. Q9 needs 5.

Audit of code that reads `tree_parent_op_idx` or ancestry for real tables:

| Site | Effect of the chain |
|------|---------------------|
| `linked_source_is_leaf_ancestor` guard (emit, 3 sites) | Now passes for chained ops, which is the point |
| `classify_where_by_table` CTE routing (:3934) | Runs before the chain on the original tree. CTE ops do not move in Phase 1. Conservative: an atom it does not route stays a cross-table condition at the leaf |
| `register_condition_linked_projections`, `build_agg_linked_projections`, GROUP BY linked projections | Leaf-relative, run after the chain |
| `assign_child_index_bounds` | Scans do not move in Phase 1 |
| `emit_child_ops` | Already pins the tree parent with `setParent` |
| pass-through drain, `QueryPlanner` key checks | Not on this path, or key-source based |

## 5a. Phase 2(a): an index scan joins the chain (written 2026-12-09)

**Why.** With Phase 1a alone a scan had to be written before the lookups
the aggregation reads, so each of them ran once for every row of the
scan. Q9 had to be `part, lineitem, ...`: four lookups for each of about
65,000 lineitem rows (SF 0.2). Written `part, partsupp, supplier, nation,
lineitem, orders`, supplier and nation are read once for each partsupp
row, about 8,600 times. Before Phase 2(a) that order was refused:
lineitem is keyed from partsupp, so it stayed beside supplier and nation,
and the aggregation on orders could not read nation.

**The rule.** One more kind of op may move in the §5 algorithm: an
INDEX_SCAN that is INNER or LEFT. The line

```
  if i is not a PK_LOOKUP / UNIQUE_LOOKUP: continue           (stays put)
```

becomes "if i is not a PK or unique-key lookup and not an INNER or LEFT
INDEX_SCAN". The rest is unchanged: every key source on the chain, and
only INNER PK and unique-key lookups between the chain's end and the key
source. The moved scan becomes the chain's end.

- The lookups in between return at most one row per parent row, so the
  scan runs as often as before, with the same key; an INNER lookup without
  a match removes the row in both trees (§4).
- A scan is not a lookup, so nothing written after a scan moves across
  it. A lookup keyed from above the scan stays beside it (Phase 2(b),
  sa-P2), and so does a second scan (Phase 2(c)).
- A LEFT scan may move, like a LEFT lookup in Phase 1a. It gets no new
  descendants: only ops keyed from it follow it.
- **The match bits of a LEFT scan in the middle did not survive its
  batches (found and fixed 2026-12-09).** For an outer-joined
  scan that is not the leaf, DBSPJ finds the parent rows without a row by
  a match bit on the row of the scan above (`execTRANSID_AI` sets it,
  `handleAggAncestorComplete` reads it when the scan has completed all
  fragments). `cleanupBatch` clears the bits of the active nodes on every
  buffered row before a NEXTREQ, and the scan is active while it has more
  batches. A parent row whose rows came in an earlier batch is then
  without the bit and gets a NULL-extended row as well. In
  `testJoinAggScanBelowLookup` C3 (6000 root rows, 13,500 fact rows)
  COUNT(*) was too high in every group, by a number that changed between
  runs, while COUNT and SUM of the last table's column were right. The
  existing tests of the shape (`testMultiOuterJoinAggNdbApi` Tests 4, 6,
  7, 13) have a few rows, one batch. The shape runs without Phase 2(a)
  too: scan, LEFT scan, LEFT lookup, each keyed from the one before.
  The fix: `cleanupBatch` keeps the bit of an outer-joined scan that is
  an ancestor of the aggregation (not the root). The rows that carry the
  bits are released when their own node gets more rows. The other
  readers of the bit (`resumeBufferedNode`, the walk in `execTRANSID_AI`)
  ask about a row of the scan that exists in the current batch, for which
  the bit is set either way. Not looked at: a scan that is repeated for
  the same parent rows (`T_SCAN_REPEATABLE`, sibling scans), where a
  parent row that got its NULL-extended row now gets none on the repeat.
  No version gate.
- **The NULL-extended row below a matched lookup (found and fixed
  2026-12-09).** When an outer-joined op that is not the leaf has no
  match, DBSPJ builds the leaf's NULL-extended row from the row of the
  nearest scan above that op (`handleAggAncestorComplete`,
  `propagateNullToAggLeaf`). `appendFromParent` took every level between
  that scan and the leaf's parent as NULL (`levels < parentLevelAdjust`),
  without looking at which nodes are in `nullNodes`. A matched lookup
  between the scan and the unmatched op is on those levels, so the leaf
  read NULL for its columns:
  - `customer, nation, LEFT orders, LEFT customer` with GROUP BY `n_name`
    (a LEFT scan moved by Phase 2(a)) gave one group with a NULL name for
    the customers without a matching order;
  - `supplier, nation, LEFT customer, LEFT nation` on TPC-H data (a LEFT
    lookup, no Phase 2(a) involved) gave 1358 suppliers in a NULL-name
    group and only the matched suppliers in each nation.

  The fix, in the data nodes only and with nothing new on the wire:
  - `appendFromParent` gets the parent of the node that owns the pattern
    (from `sendJoinAggNullRow`, through `expand`). For a level below the
    row's node it finds the node the value comes from. In `nullNodes`: NULL
    as before. Otherwise it is a lookup that found its row; a lookup row
    has the row number of its parent row, so the row is in that node's map
    at the row number of the scan's row.
  - `handleAggAncestorComplete` sends no NULL row for a scan row that an
    INNER lookup between the scan and the unmatched op removed (no match
    bit of that lookup). By reading, it sent one before; no test had the
    shape. CTE lookups are left out of this check.
  - No version gate (maintainer's decision): an older data node keeps the
    wrong NULLs.
- **A scan moved in a statement with a CTE gave wrong rows at first
  (found 2026-12-09), and no scan moved in a plan with a CTE op until
  the cause was fixed.**
  `customer, nation, CTE, orders` with the scan of orders moved below
  nation and the INNER CTE lookup beside the chain counted the orders of
  every customer, also those the CTE has no row for (60 a nation where
  MySQL has 40). Not explained: the API sends `NI_INNER_JOIN` for the CTE
  lookup, and `planSequentialExec` should run customer, nation, CTE,
  orders, where a miss in the CTE lookup stops the row. A lookup chained
  past a CTE lookup (Phase 1a) has the same fault: `customer, nation, CTE,
  region` on TPC-H data counted all 30,000 customers where 6,546 have a
  row in the CTE. So does the plainest shape, `customer, CTE, orders`:
  all four cases of
  `mysql-test/suite/ronsql_cte/t/spj_cte_lookup_beside_chain.test` gave
  the figures of all customers.

  **Cause (found 2026-12-09 with the `DEBUG_CTE` trace).** The log had
  `planParallelExec` for every request and no `planSequentialExec`.
  `Dbspj::buildExecPlan` takes a request for a multi-leaf aggregation
  (RONDB-1044) when it has more than one node with `T_AGGREGATE_LEAF`,
  and it counted the leaf of the CTE body too, which aggregates into the
  CTE. `validateAggregateFlags` counts with `m_cteId == RNIL`;
  `buildExecPlan` did not. So every aggregating main query with a CTE
  ran with the parallel plan: the children of a node run in parallel, and
  the table that aggregates does so whether or not the CTE lookup beside
  it found a row. With the CTE lookup above the aggregating table, or as
  that table, a miss does stop the row, which is why the shapes tested
  before were right. The existing test of the shape, s5-3, has a CTE
  with a row for every customer.

  **Fix:** the count takes `m_cteId == RNIL`. A main query with one leaf
  then gets `planSequentialExec`, as it does without a CTE, and so do the
  CTE bodies, as they do today when the main query does not aggregate. No
  version gate. This changes the execution plan of every aggregating
  main query with a CTE, so the `ronsql_cte` suites are its regression.
  With it the scans of such statements move like any other; the case
  that failed is the value case `sa-17`.
- **A scan that is last with wide values from above: error 874 (found
  2026-12-09).** A scan with a parent gets a block of the values it
  takes from its parents with every range, one for each parent row
  (`Dbspj::scanFrag_appendRange`), and the blocks of a fragment go in
  that fragment's request. DBTUP takes less than 32768 words of
  attribute information for a scan (`ZATTR_BUFFER_SIZE`). With the scan
  below lookups, the values of those lookups are in the block too: Q10
  written orders, customer, nation, lineitem has the seven GROUP BY
  columns of customer and nation in it, 250 words at their largest
  size, for each of 990 orders a batch.
  The limit stays (the maintainer's decision: no request gathers more
  than 32768 words). The batch of the scan above is made to fit:
  - the NDB API computes the largest block of a scan and the rows that
    fit, with 4096 words set aside for the scan's own program
    (`maxRangesOfScanRequest` in `NdbQueryOperation.cpp`), and the
    nearest scan above takes the minimum in `calculateBatchedRows`;
  - `Dbspj::setLocalBatchSizes` takes the API's rows for such a scan as
    they are, and the API sends it at least DBSPJ's 990 when the blocks
    allow, so a scan with narrow blocks has the batch it had;
  - `Dbspj::scanFrag_appendRange` stops the query with 874 when a
    fragment's blocks reach the limit all the same.

  A wide block costs batch size: Q10's is 114 rows where 990 was the
  rule. No wire change. `testJoinAggScanBelowLookup` D1 and
  `ronsql_cte_dd_star_agg` sa-18 are the tests. Measured 2026-12-09 at
  scale factor 0.2: Q10 with orders first runs in 35.54 ms, and Q10
  with nation first went from 100.06 to 103.99 ms with 63% more
  fragment scans (`ronsql_cli_benchmarks.md`).

  Tried and not kept (2026-12-09): `Dbtup::scanCopyAttrinfo` puts the
  whole cached section in the interpreter's buffer at every real-time
  break of a scan, the program and the blocks of all ranges. A change
  that copied the program and the block of the current range only, for
  a scan from DBSPJ, gave no gain on Q10 (36.19 ms with it, 35.54 ms
  without): with the batch limit a request has about 11,000 words, and
  copying them is a few microseconds. The maintainer dropped it. A
  request near the limit still copies about 128 kB at every break.
- Not moved: an ANTI scan, a child without an index, and anything across
  a LEFT lookup, a CTE lookup or a scan.
- Join order stays the user's. This makes a better order possible to
  write; the planner does not choose it.

**What it relies on**, read from the code and not changed:

- NDB API: a scan child is refused only when the root is a lookup
  (`NdbQueryBuilder.cpp:1626`). `linkWithParent` (:2777) keeps a parent
  set with `setParent` when every operation the bounds link to is that
  parent or above it. A bound from further up is sent as `P_PARENT(n)`
  before the `P_ATTRINFO` word (`appendBoundValue`, :3336).
- DBSPJ: nothing checks the type of a scan's parent. Stepping up needs
  the rows of the levels in between buffered (`T_BUFFER_ROW |
  T_BUFFER_MAP`), which is set for every level when the pattern is
  parsed, lookups included. A lookup row reuses the row number of its
  parent row (`lookup_parent_row`), so the step works through lookups.
  A chain runs in the order written (`planSequentialExec`).
- No new wire element, so no version gate.
- RonSQL: emit pins the tree parent of any op type, `assign_child_index_bounds`
  runs after the chaining (a condition between the scan and a lookup it
  now hangs below becomes a bound linked to an ancestor), and EXPLAIN
  prints the tree parent.

**What no test ran before.** An INNER aggregate request with a scan below
a lookup and its bound from above that lookup. The closest were
`testMultiOuterJoinAggNdbApi` Test 5 (LEFT, bound from the parent
lookup), `ndb_spj_shapes_nulls` N14 (bound from parent and grandparent,
no aggregation), `bench_q9_ndbapi` (lookups only) and the CTE body of
Q21 (bound from the parent lookup, benchmark only). The block test in §8
is there to run the shape before RonSQL produces it.

**Recorded results.** A survey of the aggregating statements with three
or more tables in `mysql-test/suite/ronsql*` (228 of them; 7 joined
tables it could not parse) found none with an index scan written after a
lookup it takes no key from, so no recorded tree should change.

## 6. Phase 1b: probe and close the off-path hole (needs your decision)

1. The §1.1 probes, as value compares against mysqld, with data where the
   off-path scan filters or returns several rows per parent row:
   - sa-P3: a lookup leaf with an INNER INDEX_SCAN sibling that filters
     (suspected: the filter is lost);
   - sa-P4: a scan leaf with an INNER INDEX_SCAN sibling of N rows per
     parent row, COUNT(*) and SUM (suspected: no multiplicity);
   - sa-P5: the same with a LEFT INDEX_SCAN sibling (suspected: no
     multiplicity).

   sa-6 is the control for an INNER lookup off the path; Phase 1a chains
   it, so the control is sa-6 on a build without Phase 1a.
2. For each confirmed shape, add guard G1: after chaining, in an
   aggregating main query, no scan may be off the leaf's ancestor path,
   and no op below such a scan. The query fails at prepare with a
   permanent error naming the table and saying how to fix it: make the
   scan the last table. Lookups off the path stay legal (INNER ones run
   before the leaf; LEFT ones return at most one row and the existing guard
   refuses reading them). Phase 2 then makes most refused shapes legal by
   putting scans in the chain.

G1 refuses shapes that run today (wrongly, if the probe confirms the
bug). Before it lands, check the recorded aggregate families
(`body_joins`, `body_bigquery`, `body_chained_keys`, the `ronsql*` and
`ronsql_fs*` suites, `ronsqltpch`) for an INNER table off the chain; each
one found becomes a value compare that Phase 1a or 2 makes legal, or a
rejection pin.

## 7. Later phases

- **Phase 2, scans in the chain.**
  - (a) An INDEX_SCAN child moves below lookups. This is a scan leaf
    below dimension lookups: `orders → customer → lineitem(scan)`.
    Written 2026-12-09, see §5a.
  - (b) An INNER INDEX_SCAN becomes a new ancestor of lookups declared
    after it.
  - (c) Scan below scan, the cross product of two fan-outs:
    `entity → measurements → events`.

  The NDB API allows scan-below-lookup when the root is a scan (only
  lookup roots are refused, `NdbQueryBuilder.cpp:1579`). In aggregate mode
  only scan-scan-lookup is tested (testJoinAggScanScan Test 6). New block
  tests first: scan → lookup → scan with the scan key from the root, and
  scan → scan → lookup with the lookup key from the root, with and without
  a LEFT leaf (match tracking).
- **Phase 3, CTE_LOOKUP in mixed chains.** INNER CTE_LOOKUPs as
  transparent ancestors and as movable ops next to real lookups. This turns
  `body_joins.inc` J16/J17 (D5) from rejection asserts into value
  compares. To verify first: a real-table leaf reading CTE outputs as
  linked projections.
- **Phase 4, CTE bodies.** Run `chainForAggregation` (and G1) on
  aggregating CTE-body scopes (`build_cte_scopes`, RonSQLPreparer.cpp:8220).
  Found 2026-12-09: a body that is not a chain did not run at all. With
  a lookup beside the path to the body's last table (`orders, customer
  c2, customer c3`, a filter on c2, GROUP BY the order's customer) the
  statement failed with error 1869, with and without an aggregating main
  query. Every real table of a CTE body is `T_CTE_SCAN`, and DBSPJ marked
  only the tables between the body's root and its last table to return
  their rows to DBSPJ (`T_CTE_INDIRECT_FEED`, E-8b); a lookup beside that
  path kept `T_CTE_SCAN` alone, and `lookup_send` sent its rows through
  the body's aggregation program too. Fixed the same day in the build
  loop of DBSPJ: when the last node of a CTE subtree is built and the
  body has an aggregate leaf, every other real-table node of the body
  gets `T_CTE_INDIRECT_FEED`. `spj_cte_lookup_beside_chain` cb-5 and
  cb-6 are its test and pass with it. It relies on
  the sequential plan for CTE bodies (§5a), in which the filtered lookup
  stops the row.
- **Phase 5, optional reordering.** Let the planner move fan-out scans
  last and filtered lookups first. That departs from query-defined join
  order, so it is your decision, and EXPLAIN must show it.
- **Link to the fanout plan.** Phase 2 together with
  `partition_hash_fanout_join_plan.md` (pruned child scans on fanout
  tables) makes entity-centric stars cheap: `entity → events` touches
  `fanout` fragments per entity instead of all of them.

## 8. Tests

### Phase 1a

New data-driven family `mysql-test/suite/ronsql_cte/include/body_star_agg.inc`,
with `ronsql_cte_dd_star_agg.test` and the four topology wrappers, a sorted
value compare against mysqld (`ronsql_compare.inc`), and fatal EXPLAIN
greps from the first record. It uses the shared TPC-H-lite schema plus
two local tables:

- `sa_partsupp`: `(ps_partkey, ps_suppkey)` hash PK, three quarters of
  `part × supplier`, so the INNER join removes rows;
- `sa_dim`: `d_code` 1..40 as hash PK, plus a unique hash index on
  `d_alt`.

Aggregates are over INT columns, to keep the SUM-over-DECIMAL and FLOAT
display artifacts (D1, D7-D9) out of the compare. The Q9 filter is
`p_size < 30`, since string literals need the QUERY_FILE form; Q9's
`LIKE` runs in the Go test.

| Case | Shape |
|------|-------|
| sa-1 | lineitem → part, orders: GROUP BY a column of each |
| sa-2 | Q9 shape: l → p (filter) → o → s → sa_partsupp (2 keys from l) → n, SUM(l_quantity * ps_supplycost) GROUP BY n_name, o_orderstatus |
| sa-3 | snowflake l → s → p → n → r: n keyed from s with the filtered p in between; EXPLAIN pins |
| sa-4 | dimension through a unique index (UNIQUE_LOOKUP); EXPLAIN pins |
| sa-5 | LEFT JOIN dimension last, read by the aggregation (NULL group) |
| sa-6 | filtering INNER dimension the aggregation does not read (§1.1; chained by Phase 1a, and correct without it too) |
| sa-7 | EXPLAIN pins the sa-2 chain (`<- l`, `<- p`, ... `<- ps`) |
| sa-P1 | LEFT JOIN in the middle, dimensions read after it: refused |
| sa-P2 | lookup after an INDEX_SCAN child, read through the scan: refused until Phase 2 |

The Go test `rdrs2-ronsqltpch` drops the Q9 skip in
`ronsqltpch/handler_test.go` and checks the result against mysqld.

Regression: the `ronsql`, `ronsql_cte` (×5), `ronsql_fs` and
`rdrs2-ronsqltpch` suites. Aggregate join EXPLAIN output changes only for
queries that now chain, and `body_joins` J16/J17 stay rejections, since
they are CTE shapes (Phase 3).

### Phase 2(a)

**Block test, to run first:** `block_unit_test/testJoinAggScanBelowLookup.cpp`
(wrappers in `ndb_push_agg`, `ndb_push_agg_jit`, `ndb_push_agg_dist`). It
builds each query as RonSQL does (`setParent` on the last lookup, bounds
with `linkedValue` of the key source, `setParallelScans(0)`) and compares
the groups with the same join run by mysqld with join pushdown off. 6000
root rows and 13,500 fact rows, so both scan levels take several batches;
every case runs again with error insert 4041.

| Case | Tree |
|------|------|
| B0 | scan → lookup → scan, bound from the lookup (the control) |
| B1 | scan → lookup → scan, bound from the root; keys from the lookup and the root |
| B2 | scan → lookup → lookup → scan, a key from every level |
| B3 | B1 where the lookup only removes rows |
| B4 | scan → scan → lookup → lookup → scan → lookup: Q9 with partsupp first |
| B5 | B1 and B2 with a LEFT scan last |
| B6 | B1 with the scanned table partitioned on the bound column (pruned scan) |
| B7 | B1 with a range bound from the lookup and the key from the root |
| C1 | scan → lookup → LEFT lookup → LEFT lookup: the NULL-extended row reads the INNER lookup |
| C2 | C1 with the first LEFT lookup keyed from the root |
| C3 | scan → lookup → LEFT scan (several batches) → LEFT lookup |
| C4 | C3 with two INNER lookups above the LEFT scan |

In the C cases the INNER lookup has no row for a fifth of the root rows,
which must get no NULL-extended row. C1 and C2 passed on 2026-12-09 with
the `appendFromParent` fix; C3 and C4 failed then on the match bits and
are the test of the `cleanupBatch` fix.

**MTR**, in `body_star_agg.inc`. The local setup adds an ordered index on
`sa_partsupp (ps_partkey)` and on `lineitem (l_partkey, l_suppkey)`, and
the tables `sa_cut` and `sa_evt` for the bound case.

| Case | Shape |
|------|-------|
| sa-8 | customer → nation → orders (scan keyed from customer), GROUP BY n_name |
| sa-9 | two lookups in between, the second (region) filtered |
| sa-10 | Q9 with partsupp first: p → ps → s → n → l → o; the same join as sa-2, so the same rows |
| sa-11 | LEFT JOIN scan last below a lookup: COUNT(*) against COUNT(o_orderkey) |
| sa-12 | filtering lookup the aggregation does not read, before the scan (ran before, as siblings) |
| sa-13 | range bound on the scan from a lookup it now hangs below |
| sa-14 | EXPLAIN pins: `INDEX_SCAN orders AS o  <- n`, the sa-10 chain, sa-13 |
| sa-P2 | unchanged: a lookup after a scan is Phase 2(b) |
| sa-P6 | an index scan does not move below a LEFT lookup: refused |
| sa-15 | a LEFT lookup in the chain below a filtered INNER lookup, a LEFT lookup keyed from it: the NULL-extended row reads part |
| sa-16 | a LEFT scan in the chain and a LEFT lookup keyed from it (one batch; C3 and C4 have the batches) |
| sa-17 | a CTE lookup beside the chain while the scan moves below a lookup (the case that failed before the fix of `buildExecPlan`) |

### Phase 1b

sa-P3, sa-P4 and sa-P5 are the §1.1 probes as value compares. Each one
that G1 covers becomes a G1 rejection pin, and Phase 2 turns it into a
value compare.
