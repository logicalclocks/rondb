# Star and snowflake schemas in RonSQL aggregation (TPC-H Q9)

Status, rewritten 2026-12-10 from the code, the tests and the history:

- **Done.** Phase 1a, the lookups of a star chain (`7edfdbcb1f2`,
  2026-11-27; tests recorded in `23fbf1853b1`), and Phase 2(a), an index
  scan moves below lookups (`919bc4ad35c`, `7644683c09e`, 2026-12-09),
  with the DBSPJ faults found on the way fixed (§3.2). TPC-H Q9 runs as
  written, and Q10 can be written with orders first.
- **Wrong results found and closed, 2026-12-10.**
  - A scan off the path from the root to the aggregating table (§4.1):
    RonSQL accepted it when the aggregation read none of its columns, and
    DBSPJ never ran the scan (lookup leaf) or did not multiply by its
    rows (scan leaf). The probes confirmed it with the predicted figures;
    guard G1 in RonSQL and a refusal in DBSPJ (error 20026) now refuse
    the shape.
  - A LEFT scan leaf below a LEFT scan of several batches got
    NULL-extended rows too many (§4.2): confirmed (testJoinAggScanBelowLookup
    L1, L2) and fixed in DBSPJ (`bceed015331`).
  - An INNER lookup that reads nothing (not the aggregation leaf, no
    child, no filter), beside a scan leaf below the same parent: its rows
    never came back to DBSPJ, so the scan the execution plan starts from
    them never ran and nothing was aggregated (§4.1, X1). Fixed in DBSPJ
    (`d153e6d12f3`). RonSQL made this tree for a lookup written after an
    INNER index scan, keyed from above it, that the aggregation does not
    read, with a table below the scan last (§4.1); since Phase 2(b) such a
    lookup moves below the scan, and the tree stays only with a LEFT scan
    (sa-23).
  - An INNER lookup beside an outer-joined scan: the rows of the scan
    ancestor it removed got a NULL-extended row of the scan, so COUNT(*)
    was too high by one for each of them (§4.3, sa-23 and
    testJoinAggScanBelowLookup X5). The sweep checked only the INNER
    lookups on the path; fixed in DBSPJ (`5c81ca2902b`). RonSQL makes the
    tree for a LEFT scan, an INNER lookup keyed from above it and a LEFT
    table below the scan.
  - An outer-joined lookup below a batched CTE lookup: every parent row
    got a NULL-extended row, the CTE's columns NULL in it
    (`testCteNdbApiOuterJoin` Test 16, 494 rows in a class where 344 are
    right, §4.5). The sweep at the scan ancestor's last fragment ran
    before the lookups of its last rows had answered; fixed in DBSPJ
    (`1688adcbaa1`), which also counts an INNER CTE lookup among the
    lookups that remove a row.
  - All tested on 2026-12-10.
- **Phase 2(b), done and tested 2026-12-10.** An INNER or LEFT lookup
  written after an INNER index scan and keyed from above it moves below
  the scan, every such lookup (decision (a), `5419d8ae544`); block tests
  E1-E3, MTR sa-20 to sa-23 (§4.3).
- **Phase 2(c), done and tested 2026-12-10 (`9f6790bcebe`).** An INNER or
  LEFT index scan written after an INNER index scan and keyed from above
  it moves below the scan; block tests F1-F4, MTR sa-24 to sa-26 and
  `ronsql_feature_view` R22 (§4.4).
- **Phase 3, the first half.** Block tests `testCteNdbApiOuterJoin`
  14-17 (a real-table leaf below an INNER CTE lookup, and a LEFT lookup
  between them) passed 2026-12-10 after the DBSPJ fix `1688adcbaa1`.
  The rule: an INNER or LEFT lookup written after an INNER CTE lookup
  and keyed from above it moves below the CTE lookup; J16/J17 become
  value compares, MTR sa-27/sa-28 (§4.5). Written 2026-12-10; the full
  regression passed 2026-12-11.
- **Phase 3, the second half.** Block tests `testCteNdbApiOuterJoin`
  18-22 (a CTE lookup below a real-table lookup) passed 2026-12-11, after
  a fix of the test itself (`94dbafcbf58`: Test 19 bound one linked value
  to two keys). The rule: an INNER or LEFT CTE lookup with a key moves
  below INNER PK, unique-key and CTE lookups, unless that keeps a table
  off the chain that the rule before kept on it; MTR sa-29 to sa-39 and
  `spj_cte_lookup_beside_chain` cb-4 (§4.5). Written 2026-12-11; the
  full regression passed the same day.
- **Wrong results found and fixed 2026-12-11:** a LEFT
  lookup of a real table in a CTE body lost the NULL-extended rows of
  the parent rows it did not match, as the body's last table
  (`0e57668030a`) and in the middle (`a05add5ac3d`). RonSQL makes both
  without chaining; MTR `body_joins.inc` J21-J23 (§4.6), not yet run.
  The block tests that found them pass (2026-12-12).
- **Phase 4, chaining in CTE bodies.** Block tests `testCteNdbApiOuterJoin`
  23-29 (each move of the phases above in a CTE body) found the faults
  above, and pass since (2026-12-12). The rule: the body of an
  aggregating CTE whose root is a real table is chained as the main
  query is; MTR sa-40 to sa-48 (sa-P7 became sa-40) and
  `spj_cte_lookup_beside_chain` cb-5 to cb-7 (§4.6). Written 2026-12-11;
  sa-40 to sa-48 passed 2026-12-12, cb-5 to cb-7 not yet run.
- **CTE scan roots.** Block tests `testCteNdbApiOuterJoin` 30-33 ran
  2026-12-11: 30-32 passed, 33 (a LEFT lookup in the middle of a body
  whose root is a CTE scan) lost the NULL-extended rows. Test 31 passed
  only by chance: the sweep read the CTE scan's state as a fragment
  scan's. Fixed in DBSPJ the same day (`ac5180ca7ed`), Tests 30-33 pass.
  Block tests 34-37 (a scan of CTE 1, an INNER lookup that drops rows)
  and MTR bs-13 to bs-18 written 2026-12-11. bs-18 returned no row: an
  INNER lookup that reads nothing dropped its rows in a CTE body, a
  fault of DBSPJ's parseDA, not of the sweep. Fixed the same day
  (`1606d0e7cf6`), with MTR bs-19 and bs-20 (INNER joins only)
  (§4.6); bs-13 to bs-20 passed 2026-12-12 on every topology, with the
  batch of the NDB API, DBSPJ's batch and a real-time break after every
  group. Tests 34-37 failed with 1869 on their first run,
  2026-12-12, a fault of the test (CTE 1's aggregation read the groups
  of CTE 0 as table columns, `0e86e0bed81`), and pass since.
- **Phase 4 for a body with a CTE scan for root**, written and tested
  2026-12-12 (`71a743ee636`): the condition on the root is gone, so
  such a body is chained as the main query is (§4.6). bs-18 to bs-20
  pin the chained trees, bs-21 keeps the tree bs-18 had, sa-49 and
  sa-50 are new.
- **Open, features.** Join reordering (§4.7, Phase 5, a decision).
- **Not pursued**, by the maintainer's decisions: a parallel dimension
  group (§2.2), raising the 32768-word request limit behind error 874,
  and copying one range's parameters per real-time break (§3.2).

The order of the remaining work and the decisions it needs are in §5.

This replaces the F-fanout item in `cte_fix_plan.md` ("Deferred feature
work") and "Next phase: F-fanout and TPC-H Q9" in
`ronsql_exec_fixes_handoff.md` §4.4. It is a different design from
`star_schema_plan.md` (RONDB-1044), see §1.2.

## 1. The problem

A pushed join aggregation has exactly one aggregating table, the
aggregation leaf. RonSQL makes the last table of the FROM list the leaf
(`QueryPlanner::plan`, `agg_leaf_idx = num_ops - 1`, QueryPlanner.cpp:579).
The leaf reads columns of other tables only as linked values, and the NDB
API can send a linked value only from a tree ancestor of the leaf
(`NdbQueryBuilder.cpp` `appendLinkedOperand`). RonSQL checks this with
`linked_source_is_leaf_ancestor` and otherwise refuses the query at
prepare time.

`QueryPlanner::plan` makes every table's key source its tree parent. In a
star every dimension takes its key from the fact table, so the dimensions
are siblings:

```
lineitem (scan, root)
  ├── part      key l_partkey        filter p_name LIKE '%green%'
  ├── orders    key l_orderkey       o_orderyear  -> GROUP BY
  ├── supplier  key l_suppkey
  │     └── nation  key s_nationkey  n_name -> GROUP BY   ** leaf **
  └── partsupp  key l_partkey, l_suppkey   ps_supplycost -> SUM
```

TPC-H Q9 needs `o_orderyear` and `ps_supplycost` at the leaf `nation`, but
`orders` and `partsupp` are not its ancestors. The star has to become a
chain, so that the last table has every column the aggregation needs among
its ancestors.

### 1.1 Why a chain gives the same result

Op `i` takes its keys only from its key sources, and every key source is
declared before `i`. In a chain in declaration order every earlier op is an
ancestor of `i`, so every key source is too. For each combination of rows
above it, `i` returns the matches it would return under its key source:
they depend only on the key-source row. So the join product is unchanged,
with two rules:

- **An INNER op** that gets new descendants removes a combination when it
  has no match. The original tree removes that combination too.
- **A LEFT OUTER or ANTI op** must not get new descendants. When it
  misses, DBSPJ NULL-extends it and does not run its children; an INNER
  child that hung there only because of the chain would then not run, and
  RonSQL has no nest metadata to express `R LEFT (B) INNER (C)`. Such an op
  may still move below INNER ops itself. Only an op keyed from it may sit
  below it.

How many rows an op returns does not change the result, only the cost:
an op below an op that returns N rows per parent row runs N times. Below
lookups (at most one row per parent row) nothing runs more often than in
the star. Below a scan it does (§4.3, §4.4).

**Join order is the user's.** RonSQL keeps the FROM order; the chain
follows declaration order, so the user decides which lookup filters first
and which table is last, that is, which one aggregates. Reordering is
§4.7.

### 1.2 Why not the RONDB-1044 multi-leaf design

`star_schema_plan.md` gives every branch its own aggregation program, and
the programs share one group table. That computes one aggregate per
branch, which is not SQL for a join: SQL aggregates the join product, an
INNER branch with no match removes the row for every aggregate, and a
branch with N rows multiplies the others N times. Multi-leaf stays what
RonSQL uses it for: merged select-list subqueries (`num_agg_leaves > 0`),
where per-branch aggregates are the intended semantics. DBSPJ requires
every multi-leaf leaf to have the same parent (DbspjMain.cpp:3190-3214),
so chaining does not run when there are merged select-list subqueries.

## 2. How DBSPJ runs an aggregating join

### 2.1 Execution order (verified 2026-12-10)

DBSPJ keeps the join tree and the execution order apart. The tree decides
which ancestor rows an op can read. The execution order (`m_next_nodes`)
is built by `Dbspj::buildExecPlan` (DbspjMain.cpp:3530):

- A request with a scan root, which every pushed aggregation has, gets
  `planSequentialExec` (:3709):
  1. all INNER lookups whose ancestors are already planned, in
     declaration order, in one sequence. A lookup that is the aggregation
     leaf is one of them;
  2. one INNER scan branch, appended after the **end** of that sequence
     and planned the same way, recursively;
  3. the non-INNER branches, in parallel after it.

  A miss stops the sequence for that row, so a filtering lookup saves
  the work after it.
- `planParallelExec` (siblings in parallel) is used only for
  lookup-rooted requests and for multi-leaf aggregation. An aggregating
  main query with a CTE got it by mistake until `876e2678acf` (§3.2).
- `startNextNodes` (:7028) starts the next ops of the plan for a row that
  has arrived at DBSPJ (:6324) or been resumed (:7001). **The leaf's rows
  never arrive at DBSPJ**: a lookup leaf's row goes to DBTUP's aggregation
  (`lookup_execLQHKEYCONF`, :12218). Nothing planned after a lookup leaf
  ever runs (§4.1).
- A scan leaf planned after an INNER scan waits for it (`TN_EXEC_WAIT |
  TN_RESUME_NODE`). The parent rows are buffered with a match bit
  (`T_BUFFER_MATCH`), and `resumeBufferedNode` (:6862) starts the leaf
  once for each parent row that has the bit.
- A lookup row has the row number of its parent row, and a scan row's
  correlation id has its scan ancestor's row in the high half. A key or
  value from further up is sent as `P_PARENT(n)` and found by walking up
  (`appendFromParent`), which needs the rows of the levels in between
  buffered (`T_BUFFER_ROW | T_BUFFER_MAP`, set when the pattern is
  parsed).

So for lookups the chain changes which rows the leaf can read, not the
order of the lookups or their number: the star `l → {p, o, s, ps}`,
`s → n` already ran as `l → p → o → s → ps → n`.

### 2.2 Not pursued: a parallel dimension group

Running the dimensions of a fact row in parallel and the leaf after all of
them (three round trips per row instead of six for Q9) was considered and
is not pursued (decision 2026-11-27). It would be a version-gated protocol
change in DBSPJ, the NDB API and RonSQL (hold the leaf back per row; linked
values from non-ancestors found by correlation id). It sends every
dimension lookup for every fact row, where the sequence stops at the first
miss: with Q9's `p_name LIKE '%green%'` keeping about 5% of the rows, about
4 lookups per lineitem against about 1.2. If it comes back, measure first
with a debug switch that forces `planParallelExec` for a single-leaf
aggregation over a star whose dimensions all match.

## 3. Done

### 3.1 The rule today

`QueryPlanner::chainForAggregation` (QueryPlanner.cpp:655) runs on the main
query when it aggregates and has no merged select-list subqueries
(RonSQLPreparer.cpp:6275-6278), after `promote_left_to_inner_for_where`
(the match types are final) and before `assign_child_index_bounds` and the
GROUP BY linked projections.

```
tail = root
for each op i after the root, in declaration order:
  if tree_parent(i) == tail:               // already below the chain's end,
    tail = i; continue                     // whatever kind of op
  if i is not a PK or unique-key lookup (any match type)
     and not an INNER or LEFT INDEX_SCAN, or i has no key columns:
    continue                                                (stays put)
  if some key source of i is not tail or a tree ancestor of tail:
    continue                                                (stays put)
  for every op a from tail up to, not including, i's deepest key source:
    if a is the root, not INNER, or not a PK or unique-key lookup:
      continue with the next i                              (stays put)
  tree_parent(i) = tail; tail = i
```

- `parent_op_idx` and `key_parent_op_idx[]` do not change: every key still
  links from its own source, which stays an ancestor.
- An op moves only below INNER PK and unique-key lookups, which return at
  most one row per parent row, so nothing runs more often than before.
- Stays put: CTE lookups and CTE scans, ANTI scans, ops without key
  columns (a scalar CTE's dummy key), and anything whose move would put a
  scan, a LEFT or ANTI op or a CTE op above it. That last check
  (QueryPlanner.cpp:687) is what Phases 2(b), 2(c) and 3 change.
- Separately, `plan()` chains sibling CTE lookups among themselves
  (QueryPlanner.cpp:528-553).
- An op that stays put behaves as before. If the aggregation reads it, the
  query is refused at emit ("Aggregation references a column from a join
  branch that is not an ancestor of the aggregation leaf",
  RonSQLPreparer.cpp:22093-22099). If it does not, the query runs, and for
  a scan that is the fault of §4.1.

Emit pins every tree parent with `setParent` (RonSQLPreparer.cpp:22008),
and EXPLAIN prints `<- parent` on every child, so a chain needs no other
change. `MAX_LINKED_PROJS` (16, a RonSQL limit) caps how many columns a
wide star can bring to the leaf; Q9 needs 5.

### 3.2 What landed

| Commit | Date | What |
|--------|------|------|
| `7edfdbcb1f2` | 11-27 | Phase 1a: `chainForAggregation` for lookups. Q9 un-skipped in `rdrs2-ronsqltpch` |
| `23fbf1853b1` | 11-30 | `ronsql_cte_dd_star_agg` recorded ×5 topologies |
| `c3cb0d938b1` | 12-09 | `testJoinAggScanBelowLookup`, the block test of Phase 2(a), run before RonSQL made the shape |
| `919bc4ad35c` | 12-09 | Phase 2(a): `isChainableScan`, an INNER or LEFT index scan moves below lookups |
| `66dd50e32de` | 12-09 | DBSPJ: the NULL-extended row of an outer-joined op that is not the leaf read NULL for a matched lookup between the scan and that op (`appendFromParent`); and no NULL row for a row an INNER lookup in between removed (`handleAggAncestorComplete`). Also hit a LEFT lookup in the middle without Phase 2(a) (TPC-H: `supplier, nation, LEFT customer, LEFT nation`) |
| `68387cf45e9` | 12-09 | DBSPJ: an outer-joined scan above the aggregation keeps its match bits between its batches (`cleanupBatch`); a LEFT scan in the middle of several batches got NULL rows too many |
| `876e2678acf` | 12-09 | DBSPJ: an aggregating main query with a CTE is not a multi-leaf aggregation (`buildExecPlan` counted the CTE body's leaf, chose the parallel plan, and an INNER CTE lookup beside the chain removed no row) |
| `7644683c09e` | 12-09 | Phase 2(a) also in a statement with a CTE (precaution lifted, sa-17) |
| `d3727cf994d` | 12-09 | DBSPJ: in a CTE body only the aggregating table feeds the aggregation (every other real-table node gets `T_CTE_INDIRECT_FEED`); a body with a lookup beside its path failed with 1869 |
| `ffac08ad96b`, `c9b09645888` | 12-09 | Error 874: a scan below lookups gets the values of those lookups in its per-range parameter block, and DBTUP takes less than 32768 words per request. The API sizes the batch of the scan above so the blocks fit (`maxRangesOfScanRequest`, `calculateBatchedRows`), DBSPJ takes it (`setLocalBatchSizes`) and still stops with 874 if a fragment's blocks reach the limit |

None of the DBSPJ fixes has a version gate (maintainer's decision): an
older data node keeps the fault.

Phase 2(a) was reopened by the maintainer on 2026-12-09 for every
aggregating query. Why it matters: with lookups only, a scan had to be
written before the lookups the aggregation reads, so each ran once per
scan row. Q9 written `part, partsupp, supplier, nation, lineitem, orders`
reads supplier and nation once per partsupp row (about 8,600 times at
SF 0.2) instead of once per lineitem row (about 65,000). Measured at
SF 0.2 (`ronsql_cli_benchmarks.md`): Q10 with orders first 35.54 ms; with
nation first 100.06 → 103.99 ms, as the wide blocks cut the batch from
990 to 114 rows and made 63% more fragment scans.

Decided not to do: raise the 874 limit (no request gathers more than
32768 words), and copy only the current range's parameter block at each
real-time break in `Dbtup::scanCopyAttrinfo` (no gain on Q10: 36.19 against
35.54 ms; a request near the limit still copies about 128 kB per break).

### 3.3 Tests that exist

- **MTR** `ronsql_cte/include/body_star_agg.inc` (`ronsql_cte_dd_star_agg`
  and its four topology wrappers), sorted value compares against mysqld
  with fatal EXPLAIN greps:
  - Phase 1a: sa-1 (two dimensions), sa-2 (Q9 shape), sa-3 (snowflake),
    sa-4 (unique-key lookup), sa-5 (LEFT dimension last), sa-6 (filtering
    dimension the aggregation does not read), sa-7 (EXPLAIN of the sa-2
    chain); sa-P1 (LEFT in the middle, dimensions after it: refused) and
    sa-P2 (a lookup after a scan, read through the scan: refused).
  - Phase 2(a): sa-8 .. sa-18 (scan below one or two lookups, Q9 with
    partsupp first, a LEFT scan last, a range bound from a lookup, LEFT
    lookups and LEFT scans in the chain, a CTE lookup beside the chain,
    the 874 batch case) and sa-P6 (no move below a LEFT lookup: refused).
  - §4.1: sa-P4, P5 and P7 (a scan beside the path, refused by G1; P7
    in a CTE body); sa-19 (NOT EXISTS with an INNER lookup the
    aggregation does not read: runs as NOT IN, compared with mysqld, the
    plan pinned).
  - Phase 2(b), §4.3: sa-20 and sa-21 (were the rejections sa-P2 and
    sa-P3), sa-22 (a lookup the aggregation does not read moves below
    the scan, a scan below it), sa-23 (the same with LEFT scans: the
    lookup stays beside, X1's tree through RonSQL; wrong before
    `5c81ca2902b`).
  - Phase 2(c), §4.4: sa-24 (was the rejection sa-P4), sa-25 (a LEFT
    scan leaf below an INNER scan), sa-26 (a lookup leaf below a moved
    scan); sa-P4 is gone, sa-P5 and sa-P7 get G1's new last sentence.
    `ronsql_feature_view` R22 (two fact tables keyed from the customer)
    runs.
  - Phase 3, §4.5: sa-27 (LEFT lookups below an INNER CTE lookup, the
    leaf reads the CTE: Test 16 through RonSQL), sa-28 (a lookup below
    a single-group CTE lookup, whose lookups go one per row).
- **MTR** `ronsql_cte/include/body_joins.inc` J16/J17 (`customer, CTE,
  nation`, the aggregation reads the CTE and nation): refused until
  Phase 3, value compares with EXPLAIN pins since.
- **MTR** `ronsql_cte/t/spj_cte_lookup_beside_chain.test`: an INNER CTE
  lookup beside the chain (four cases, wrong before `876e2678acf`) and
  cb-5/cb-6, a CTE body with a lookup beside its path (`d3727cf994d`).
  Since Phase 3 nation moves below the CTE lookup in cb-2 and cb-3, so
  only cb-1 (a scan) and cb-4 (the CTE lookup after nation) keep it
  beside.
- **Block** `testCteNdbApiOuterJoin` 14-17 (in `ndb_push_agg`,
  `ndb_push_agg_jit`): a real-table leaf below an INNER CTE lookup,
  INNER (14) and LEFT (15), a LEFT lookup between them (16), and all
  three with error insert 17543 (17); passed 2026-12-10 after
  `1688adcbaa1`.
- **Block** `testJoinAggScanBelowLookup` (in `ndb_push_agg`,
  `ndb_push_agg_jit`, `ndb_push_agg_dist`; 6000 root rows, 13,500 fact
  rows, every case again with error insert 4041): B0-B7 (scan below one
  or two lookups, keys from every level, pruned, range bound), C1-C4 (LEFT
  lookups and a LEFT scan of several batches in the chain), D1 (874),
  L0-L2 (a scan below a scan below the root, INNER and LEFT, §4.2), X1-X4
  (an op beside the one before it below the root: X1 a scan leaf beside
  an INNER lookup, X4 beside a LEFT lookup, both compared with mysqld; X2
  and X3 a scan beside the path, refused with 20026), E1-E3 (a lookup
  below an INNER scan that is not the root, keyed from the root: an
  INNER and a LEFT lookup leaf, and a lookup in the middle, INNER and
  LEFT; §4.3), X5 (sa-23's tree: LEFT scans beside an INNER lookup,
  wrong before `5c81ca2902b`), F1-F4 (a scan below an INNER scan,
  bound from the root, Phase 2(c); passed 2026-12-10). `SBL_CASES` in
  the environment limits a run to the cases whose label starts with one
  of its comma-separated prefixes (when run directly; MTR does not pass
  it).
- **Go** `rdrs2-ronsqltpch`: Q9 and Q10 forms compared with mysqld.

## 4. What remains

### 4.1 Scans off the leaf's path (was Phase 1b): refused since 2026-12-10

**Result.** The probes ran on 2026-12-10 (then as
`ronsql_cte_star_offpath_p3/p4/p5`) and gave RonSQL's figures to the unit
as read from the code: sa-P3 60 customers a region where mysqld has 40,
sa-P4 214/215 rows a day where mysqld has 642-645 (×1, the orders of a
customer came in one batch), sa-P5 the same ×1 figures where mysqld has
1085-1145. Guard G1 (`check_aggregation_scans_on_path`) and the DBSPJ
refusal (`DbspjErr::OffPathAggScan`, 20026) now refuse the shape; the
probes are rejection pins in `body_star_agg.inc` (sa-P3, P4, P5, and
sa-P7 in a CTE body), and `testJoinAggScanBelowLookup` X1-X3 build the
trees through the NDB API (X1, a lookup beside the path, runs; X2, X3 are
refused with 20026). All of it passed on 2026-12-10.

**A third fault, found by X1.** X1 was meant as the control that a lookup
beside the path is joined right: root scan, an INNER lookup below it, and
the scan leaf beside the lookup. It gave no group at all where mysqld has
7. X4, the same with the lookup LEFT, was right: DBSPJ plans an
outer-joined lookup after the scan, which then starts from the root's
rows. A trace (`DEBUG_CTE`, `DEBUG_SCAN_PARENT_ROW`) showed the cause.
`startNextNodes` never ran for the lookup, which lacked
`T_EXPECT_TRANSID_AI`. The API gives a node of an aggregating query no
user projection unless it is the aggregation leaf. A lookup without a
child or a filter then has nothing for the attribute section of
`Dbspj::parseDA`, which was skipped, the correlation-factor read with
it. So its rows never came back to DBSPJ, and the scan that
`planSequentialExec` runs after the INNER lookup sequence never got a
parent row. Fixed in `d153e6d12f3`: such a lookup reads its correlation
factor, as it does in a query that is not aggregating (every op there
has a user projection). The same gap had been closed for CTE lookups by
`cteAggOuterIntermediate`. RonSQL made the tree too, though the first
reading here said it did not: a lookup written after an INNER index
scan and keyed from above it stayed beside the scan, and when the
aggregation did not read it and a table below the scan came last, the
tree was X1's one level deeper, `customer, orders, sa_cut, sa_evt` with
sa_evt keyed from orders. sa-19 looked for it through an anti-join and
missed it (RonSQL runs a NOT EXISTS with a join as NOT IN over a
subquery that runs first). Since Phase 2(b) (§4.3) such a lookup moves
below the scan (sa-22); the tree stays when the scan is LEFT, which
sa-23 compares with mysqld. Its first run found a fourth fault (§4.3).

The text below is the analysis as it stood before the probes.

**What RonSQL accepts.** The emit guards check only the linked values the
aggregation reads (RonSQLPreparer.cpp:22076, :22093, :22116). A WHERE
conjunct on one table becomes that table's own filter and no linked value.
`validateAggregateFlags` (DbspjMain.cpp:3076) checks the leaf count, that
the leaf is a tree leaf and the node count, not ancestry. So an aggregating
join is accepted when the aggregation reads nothing of a scan that §3.1
leaves off the leaf's path: a scan written before the leaf and not its key
source, beside a leaf that cannot move below it.

**What DBSPJ does with it** (§2.1, read from the code; root R, off-path
scan S, leaf L):

| Shape | Execution plan | Result |
|-------|----------------|--------|
| lookup leaf, INNER scan S beside it | R → L → S | **S never runs**: L's rows do not come back to DBSPJ, so S never gets a parent row. S's filter and its rows per parent are lost |
| lookup leaf, LEFT scan S beside it | R → L, S in step 3 after L | S never runs; right only when S has at most one row per parent |
| scan leaf, INNER scan S beside it | R → S → L, L waits | S's filter holds. L is started once per parent row that S matched: ×1 instead of ×N. When S takes several batches, `cleanupBatch` clears the bit and the next batch sets it again, so L counts k times, k being the number of S batches with rows of that parent row: the figure depends on batch sizes |
| scan leaf, LEFT scan S beside it | R → {L, S} in parallel | ×1. L is `T_SCAN_REPEATABLE` (DbspjMain.cpp:14543): if S has more batches and a batch sent evicted groups, `SCAN_NEXTREQ` may restart L and aggregate its round again (medium confidence) |

This is also the only case in which an aggregate scan is repeated, so the
match bits of a repeated scan (left open in the Phase 2(a) work) need no
separate work: they go with this item.

**Nothing depends on it.** An audit on 2026-12-10 of the MTR families
(142 aggregating statements of three or more tables in `ronsql*`), the
recorded EXPLAIN trees, `rdrs2-ronsqltpch`, the `.bench_tpch` registry and
the block tests found no single-leaf aggregation with a scan off the path.
The nearest are sa-P2 (refused) and `ronsql_feature_view` R22/R37
(commented out). So refusing the shape changes no recorded result.

**Work.**

1. **Probes**, run once as value compares against mysqld to show the
   fault, then kept as rejection pins under G1. Data of `body_star_agg.inc`:
   - sa-P3, lookup leaf and a filtering INNER scan beside it. Customers
     101..300 have one order with `o_orderkey > 1300`, so MySQL counts 8
     per nation; a scan that never runs gives 12:
     ```sql
     SELECT n.n_name, COUNT(*) AS cnt, SUM(c.c_custkey) AS cs
     FROM customer AS c
     JOIN orders AS o ON o.o_custkey = c.c_custkey
     JOIN nation AS n ON n.n_nationkey = c.c_nationkey
     WHERE o.o_orderkey > 1300 GROUP BY n.n_name;
     ```
   - sa-P4, scan leaf and an INNER scan beside it with 3 rows per
     customer. MySQL counts 4500 in all; ×1 gives 1500, several batches
     something in between:
     ```sql
     SELECT e.e_day, COUNT(*) AS cnt, SUM(e.e_val) AS vs
     FROM customer AS c
     JOIN orders AS o ON o.o_custkey = c.c_custkey
     JOIN sa_evt AS e ON e.e_cust = c.c_custkey
     WHERE o.o_orderkey > 600 GROUP BY e.e_day;
     ```
   - sa-P5, sa-P4 with `LEFT JOIN orders AS o ON o.o_clerk = c.c_custkey`
     and no WHERE: customers 1..40 have about 32 rows, the others one
     NULL-extended row.
   Phase 2(b) makes sa-P3 legal and Phase 2(c) sa-P4; they then become
   value compares. sa-P5 stays refused: the leaf cannot move below a LEFT
   op (§1.1).
2. **Guard G1 in RonSQL.** After `load()` (so after chaining) and before
   `compile()`, next to `validate_cte_execution_shapes()`
   (RonSQLPreparer.cpp:376-380), which already walks the main plan and
   every CTE body's plan. In an aggregating scope with a single leaf
   (`num_agg_leaves == 0`), refuse an INDEX_SCAN or TABLE_SCAN that is not
   the leaf and not its tree ancestor; an op below it goes with it. A
   permanent error that names the table and says what to do: make the scan
   an ancestor of the last table, or the last table. Lookups and CTE ops
   off the path stay legal: an INNER one runs before the scan branch and
   its miss stops the row (sa-6, cb-1; for a lookup that reads nothing
   only since `d153e6d12f3`, see X1 above), a LEFT one returns at most
   one row.
3. **Refusal in DBSPJ** (chosen by the maintainer, with G1).
   `validateAggregateFlags` refuses a main-query scan that is neither the
   leaf nor its ancestor, with a new DbspjErr, for other NDB API users that
   build the tree themselves. Data nodes only, no wire change. Same
   exemptions as G1; CTE bodies are left to G1.

As built (2026-12-10): G1 runs after `load()` for the main query when it
aggregates over a join and for every aggregating CTE body, skips
multi-leaf plans, and refuses the first INDEX_SCAN or TABLE_SCAN that is
not the last table and not its tree ancestor, with an UNSUPPORTED error
that names the scan and the last table. sa-P2, refused before by the emit
guard because the aggregation reads the scan, now gets G1's message. The
DBSPJ check runs after the ancestor marking in `validateAggregateFlags`,
for a single leaf, on main-query scan nodes with neither
`T_AGGREGATE_LEAF` nor `T_AGGREGATE_ANCESTOR`.

### 4.2 Fixed: a LEFT scan leaf below a LEFT scan of several batches

**Result.** Confirmed on 2026-12-10 by `testJoinAggScanBelowLookup` L1
(`root → LEFT fact → LEFT det`) and L2 (the same below an INNER lookup),
with and without error insert 4041: COUNT(*) too high by a number that
changed from run to run, COUNT and SUM of the leaf's column right. L0,
the INNER control, passed. Fixed in `bceed015331`:
`handleAggAncestorComplete` returns for a scan that has not completed all
its fragments, as its deferral already did for lookups; the final sweep
is `handleScanAggAncestorComplete`'s, and the walk still sweeps the scan
when the leaf completes after it. L0-L2 and the outer-join regression
passed with it. The analysis as it stood before follows.

The shape `R → LEFT S1 → LEFT S2`, S2 the leaf, is a plain chain, legal
today and not moved by anything, e.g.
`customer c LEFT JOIN orders o ON o.o_custkey = c.c_custkey LEFT JOIN
lineitem l ON l.l_orderkey = o.o_orderkey`.

After each round of S2, `handleAggLeafScanComplete` walks up
(DbspjMain.cpp:13008-13026) and runs `handleAggAncestorComplete` on S1
whenever S1's completed bit is set. For a scan that bit is set at the end
of each of its batches (`scanFrag_countSignal` :17782, :18187), not when
all its fragments are done, and the deferral in `handleAggAncestorComplete`
(:13192) is for lookups only. A row of R whose S1 rows come in a later
S1 batch would then get a NULL-extended row now and its real rows later:
COUNT(*) too high. The mid-batch sweep `handleAggScanBatchComplete`
(:13044) does wait, but only sweeps lookups. Medium confidence.

No test has the shape with several batches: `testMultiOuterJoinAggNdbApi`
Test 13 (`R → LEFT S → LEFT S`) has a few rows; C3/C4 have a lookup leaf.

**Work.** A block test first: Test 13's tree with the sizes of
`testJoinAggScanBelowLookup` (thousands of root rows, some without S1
rows, S1 in several batches), compared with mysqld, with and without
error insert 4041; and an MTR value compare. If it fails: sweep a scan
ancestor from this walk only when `m_frags_complete == m_fragCount`, as
`handleAggScanBatchComplete` does. This comes before Phase 2(c), whose LEFT
variants depend on it.

### 4.3 Phase 2(b): a lookup below an INNER scan

**Status: done and tested 2026-12-10, decision (a).** Block tests
E1-E3 (`97729cca3c2`), the RonSQL rule and MTR sa-20 to sa-23
(`5419d8ae544`), the DBSPJ fix sa-23 called for (`5c81ca2902b`, block
test X5 `8e1ea675c10`). The kernel needed no change for the lookup
below the scan, as expected. The text below the "As built" and
"A fourth fault" paragraphs is the plan.

**As built.** `chainForAggregation` accepts an INNER INDEX_SCAN that is
not a semi-join (`first_match`) as a new ancestor of a moving INNER or
LEFT lookup (`isInnerScanAncestor`, `mayMoveBelowScan`); an ANTI lookup,
which E1-E3 do not run, stays, and a scan still moves only below
lookups. Every such lookup moves (decision (a)). The rejection pins
sa-P2 and sa-P3 became sa-20 and sa-21, value compares with EXPLAIN
pins of the lookup below the scan; sa-22 is a lookup the aggregation
does not read, with a scan below it, which moves as well, and sa-23 is
the same with LEFT scans, where it stays beside (§4.1, X1). sa-P4, P5
and P7 stay refused (a scan beside a scan, a LEFT scan, a CTE body).
No existing EXPLAIN pin or printed join plan has a lookup that moves.

**A fourth fault, found by sa-23.** sa-23 (`customer LEFT JOIN orders
ON o_clerk, JOIN sa_cut ON the customer's nation, LEFT JOIN sa_evt ON
the order's customer`) gave COUNT(*) 12 too high in each segment, with
COUNT(e_val) and the SUM right: each of the 60 customers that sa_cut
removes got a NULL-extended row of orders. `planSequentialExec` runs
the INNER lookups below a scan before the outer-joined branches, so the
LEFT scan of orders was not started for those customers and they had
no match bit for it. `handleAggAncestorComplete` gives every row of the
scan ancestor without that bit a NULL-extended row, and skipped the
rows an INNER lookup had removed only for the INNER lookups on the
tree path between the node and the scan ancestor; sa_cut is beside the
scan. Fixed in `5c81ca2902b`: the sweep also requires the match bit of
every INNER real-table lookup among the node's predecessors in the
execution plan, under the same scan ancestor and reached from it
through INNER nodes. The lookup sets that bit on the scan-ancestor row
in `execTRANSID_AI`, also when it reads nothing since `d153e6d12f3`.
The leaf sweep (`handleAggLeafScanComplete`) was right: with a sibling
sequence the parent rows are a map, and it walks only the ranges the
leaf was started for. RonSQL makes this tree today (Phase 2(b) does not
move a lookup below a LEFT scan); block test X5 builds it through the
NDB API.

**Makes legal:** sa-P2 (a lookup the aggregation reads, written after a
scan and keyed from above it) and sa-P3 (§4.1).

**RonSQL.** The check at QueryPlanner.cpp:687 also accepts, as a new
ancestor of a moving lookup, an INNER INDEX_SCAN that is not a first-match
scan. Nothing in emit assumes no lookup below a scan: emit pins any tree
parent, lookups have no bounds, and a condition between the scan and the
moved lookup becomes a filter at the leaf.

**Cost, and a decision.** A lookup below a scan runs once per scan row,
with the same key N times (sent as `P_PARENT`), instead of once per parent
row, and its miss no longer saves the scan. So:
- (a) move every lookup the rule allows, as Phase 1a does; or
- (b) move a lookup below a scan only when it has to be there: it is the
  leaf, the aggregation reads it, or an op that has to move takes a key
  from it. An INNER lookup that only filters stays beside the scan, runs
  once per parent row before it, and its miss still stops the row (§2.1).

Recommended: (b). It needs the set of tables the aggregation reads before
chaining runs; the GROUP BY and aggregate columns are resolved by then,
but the linked values are registered later, so where to take the set from
is to be settled when it is written. **Decided 2026-12-10 by the
maintainer: (a).**

**Kernel: should need no change** (read from the code, medium-high
confidence). The scan's branch picks the lookup up in step 1 of
`planSequentialExec`, so it runs once per scan row. The `P_PARENT` key
makes R `T_BUFFER_ROW | T_BUFFER_MAP`, and since `cleanupBatch` releases
only the scan's rows, its later batches still find R's rows. A LEFT lookup
in the middle is swept over the scan's rows after each scan batch (the
lookup deferral, :13192), and its NULL-extended row is built from the scan
row. No `ndbrequire` on the path. Untested: no aggregate test takes a key
(rather than a value) from above a scan, and none has a LEFT lookup in the
middle below an INNER scan that is not the root.

**Tests first**, block, in `testJoinAggScanBelowLookup`, with and without
4041: E1 `root → fact (bound root.id) → dim (key root.dim_id, leaf)`; E2,
E1 with a LEFT leaf; E3, a LEFT lookup between the scan and a lookup leaf.
Then MTR: sa-P2 and sa-P3 as value compares, an EXPLAIN pin of the lookup
below the scan, and a filtering lookup that under (b) stays beside it.

### 4.4 Phase 2(c): a scan below an INNER scan

**Status: done and tested 2026-12-10.** Block tests `3193de8e43c`, the
RonSQL rule and MTR `9f6790bcebe`. The plain chains of the tests below
are covered by L0-L2 already, so F1-F4 in `testJoinAggScanBelowLookup`
are:
F1 a scan leaf below a scan, bound from the root (n * n rows a root); F2
a lookup leaf below such a scan; F3 a LEFT scan leaf bound from the
root; F4 a lookup leaf below two scans keyed one from the other, with no
lookup between. The rule needs no decision, since G1 refuses the scan
left beside.

**As built.** `mayMoveBelowScan` in `chainForAggregation` also takes an
INNER or LEFT index scan that is not a semi-join, so it moves below an
INNER index scan (`isInnerScanAncestor`) as a lookup does since Phase
2(b); a semi-join scan, whose first-match leaf below a scan that is not
the root no test runs, stays. The rejection sa-P4 became the value
compare sa-24; sa-25 is a LEFT scan leaf below an INNER scan, sa-26 a
lookup leaf below a moved scan (2(b) and 2(c) together), all with
EXPLAIN pins; `ronsql_feature_view` R22 is enabled. G1 now refuses only
a scan below a LEFT scan or in a CTE body (sa-P5, sa-P7; R37 stays
disabled), and the last sentence of its message says so. Before this
change every query it makes legal was refused by G1, so no other plan
changes.

**Makes legal:** sa-P4 (§4.1) and `ronsql_feature_view` R22 (customers,
transactions, events, all INNER; commented out since its comment's
"crash in NdbQueryBuilder::appendParamConstructor", which no longer
applies, as the guard now refuses it). R37, the same with two LEFT joins,
stays refused: the leaf cannot move below a LEFT scan.

**RonSQL.** The same transparent INNER INDEX_SCAN for a moving scan.

**Kernel.** In a pure chain no scan is `T_SCAN_REPEATABLE`, so no repeat
is involved: the lower scan gets fresh ranges for every batch of the upper
one. Its cost is the product SQL needs anyway, one range per upper-scan
row. The 874 batch fitting now limits the middle scan's batch. Untested in
aggregate mode: `R → S1 → S2` with S2 the leaf, INNER, in any form;
`R → S1 → S2 → lookup leaf` with no lookup in between; a bound that steps
up over a scan level (B4 takes keys from a scan ancestor only through
lookups); every LEFT variant with several batches (§4.2).

**Tests first**, block, with and without 4041, several batches at both
scan levels: F1 `R → S1 → S2` (leaf); F2 `R → S1 → S2 → lookup` (leaf);
F3, S2 bound from R; F4, S2 a LEFT leaf (after §4.2). Then MTR sa-P4 and
R22 as value compares.

### 4.5 Phase 3: CTE lookups in the chain

**Status, 2026-12-11.** The block tests of both halves passed, the
first ones after a DBSPJ fix. The first half of the rule and its MTR
cases were written 2026-12-10 and passed the full regression 2026-12-11;
the second half and its cases were written and passed it 2026-12-11.

**Block tests.** `testCteNdbApiOuterJoin` 14-17 (3000 parent rows in
root batches of 64, `cte0` with groups for 500 of the 550 refs,
`oj_bt_src` as the real table):
- Test 14: an INNER real-table leaf below an INNER CTE lookup, keyed
  from the CTE lookup's output and from the parent, reading the CTE's
  `total` through a linked projection;
- Test 15: a LEFT leaf keyed from the parent;
- Test 16: a LEFT lookup between the CTE lookup and a LEFT leaf, whose
  NULL rows come from the sweep;
- Test 17: all three under error insert 17543 (the CTE lookup is
  batched with a cap of 2 keys).

The first run failed Tests 16 and 17 (class 0: 494 and 375 rows where
344 are right). The sweep for the LEFT lookup waited for the nodes run
before it only while the scan ancestor still had fragments to scan, so
the sweep at the scan's last fragment (`scanFrag_aggScanComplete`) ran
before the batched CTE lookup had sent the keys of its last batches:
every parent row got a NULL row, with the CTE's columns NULL in it. And
the parent rows that the CTE lookup removed got a NULL row too, since
CTE lookups were left out of the INNER lookups the sweep checks. Fixed
in `1688adcbaa1` (`Dbspj::handleAggAncestorComplete` waits for the
nodes run before the lookup also after the scan's last fragment,
`reportAncestorsComplete` runs the waiting sweep, and an INNER CTE
lookup counts among the lookups that remove a row); all four passed
2026-12-10.

**Before.** `body_joins.inc` J16/J17 (`customer JOIN cte cust JOIN
nation`, GROUP BY a nation column) were rejection pins: the CTE lookup
became the chain's end, nation could not move below it, and the emit
guard refused the query. Writing nation first does not help: a CTE
lookup does not move.

**The rule, first half (written 2026-12-10, tested 2026-12-11).** An INNER CTE lookup is
transparent for an INNER or LEFT PK or unique-key lookup
(`isInnerCteLookupAncestor`, `mayMoveBelowCteLookup` in
`QueryPlanner.cpp`): such a lookup, written after the CTE lookup and
keyed from above it, moves below it, as below an INNER PK lookup. The
CTE lookup finds at most one row for a parent row, so the lookup runs
no more often. Kept out, as no test runs them below a CTE lookup:
- a scan;
- an ANTI lookup;
- a CTE lookup that `plan()` chained a CTE lookup written after the
  moving lookup to: the moved lookup would become a sibling of that CTE
  lookup, off the path to the last op. It stays below its key source,
  as before.

MTR:
- J16/J17 are value compares with EXPLAIN pins
  (`[INNER] PK_LOOKUP nation AS n  <- cust`);
- sa-27 is Test 16 through RonSQL: `customer, oc, LEFT sa_cut, LEFT
  nation`, the leaf reading `oc.late`, with the 40 customers in nations
  20..24 in the NULL group;
- sa-28 is the same move below a single-group CTE, whose lookups go one
  per row (constant owner) instead of in batches;
- `spj_cte_lookup_beside_chain` cb-2 and cb-3 now have nation below the
  CTE lookup (re-pinned); cb-1 (a scan) and cb-4 (the CTE lookup after
  nation) keep it beside.

The expected rows are computed from the data formulas.

**Second half.** A CTE lookup that moves below the chain's end
(`customer, nation, cust`, the aggregation on the CTE reading nation),
which also chains `customer, cte1, nation, cte2`. The CTE lookup's key
pattern then takes a value from a grandparent row, and its
parent-batch-complete hook follows a lookup parent.

Block tests, passed 2026-12-11: `testCteNdbApiOuterJoin` 18-22, with d
the INNER lookup of `oj_bt_src` on `p.id` (it removes the ids
1000..2999), each op pinned below the one before it, and the leaf
grouping by `p.cls` and reading every table above it:
- Test 18: `p -> d -> m`, the CTE lookup the leaf, INNER and LEFT;
- Test 19: `p -> m1 -> d -> m2`, a real lookup between two CTE lookups
  (`customer, cte1, nation, cte2`), m2 on `cte1` keyed on `p.id`, INNER
  and LEFT;
- Test 20: `p -> d -> m -> x`, the CTE lookup in the middle with a real
  leaf below it: INNER m with x keyed on `p.id`, LEFT m with x LEFT on
  `m.grp`;
- Test 21: Tests 18 and 20 on a single-group CTE (`WHERE grp = 7`, a
  constant owner), so the CTE lookup goes one per row;
- Test 22: Tests 18-20 under error insert 17543.

The first run failed Tests 19 and 22 while the query was being
defined: Test 19 gave the same `linkedValue(p, "id")` to the keys of d
and m2, and an operand binds to one column only
(QRY_OPERAND_ALREADY_BOUND). Fixed in the test (`94dbafcbf58`); RonSQL
makes a linked value for every key of every op, so it cannot do the
same.

**The rule, second half (written and tested 2026-12-11).** An INNER or LEFT CTE
lookup with a key moves below INNER PK and unique-key lookups and INNER
CTE lookups (`isChainableCteLookup` in `QueryPlanner.cpp`), keeping its
tree parent as an ancestor: a CTE lookup that `plan()` chained to the CTE
lookup before it moves only to a chain end below that one. Kept out, as
no test runs them: a move below a scan, ANTI and semi-join CTE lookups,
keyless ones (scalar and single-row cross joins), and plans with a CTE
scan for root.

A moved CTE lookup can keep a later table off the chain: in sa-17
(`customer, nation, cte, orders`) the scan of orders moves below nation
but not below a CTE lookup, so with the CTE lookup below nation it would
stay beside the chain, and the aggregation on it could not read nation:
a query that runs today would be refused. So `chainForAggregation` walks
twice, with CTE lookups that move and with the rule of the first half
(which keeps the exclusion for a CTE lookup that `plan()` chained one to),
and keeps the first tree only when its chain holds every op of the
second one's. Then every op has at least the ancestors it had before: an
op that moves keeps its tree parent as an ancestor, so the aggregation
reads what it read and the scans on the leaf's path stay on it (G1).

MTR (`body_star_agg.inc`), value compares with EXPLAIN pins:
- sa-29/30: `customer, nation, oc`, the CTE lookup INNER and LEFT below
  nation (Test 18);
- sa-31/32: `customer, oc, nation, os`, nation between two CTE lookups
  that `plan()` chained, os INNER and LEFT (Test 19); oc and os take
  their keys from the same customer column;
- sa-33: `customer, nation, oc, region`, a lookup below the moved CTE
  lookup; sa-34: the CTE lookup LEFT with a LEFT lookup keyed from its
  output, a NULL key in its NULL-extended rows (Test 20);
- sa-35: a LEFT single-group CTE below nation, one lookup per row
  (Test 21);
- sa-36/37: `orders, customer, ow`, the CTE lookup keyed from the root on
  the nullable `o_clerk`, INNER and LEFT: a NULL key sends no lookup;
- sa-38: sa-17's tables pinned, the CTE lookup kept beside the chain;
- sa-39: sa-31 with nation LEFT: os could not follow nation, so nation
  stays below customer (the exclusion of the first half, now decided by
  the comparison).
`spj_cte_lookup_beside_chain` cb-4 (`customer, nation, CTE, region`) has
the CTE lookup below nation and region below it (re-pinned); cb-1 keeps
it beside the path. The expected rows are computed from the data
formulas. No other recorded plan changes: the other existing queries
with a CTE lookup written after a lookup key it from that lookup, or
have a CTE scan for root.

**API and kernel.** A linked value from a CTE op resolves on its virtual
table (NdbQueryBuilder.cpp:1082-1105), the CTE lookup's serialization
carries a child projection (:3720-3813), and its key pattern takes
`P_PARENT`. A CTE lookup in the middle of an aggregating chain also runs
with a CTE leaf below it (batched, `cte_lookup_batch_intermediate_plan.md`,
cb-12..17).

### 4.6 Phase 4: chaining in CTE bodies

**Today.** `build_cte_scopes` (RonSQLPreparer.cpp:11179) plans a body
without chaining, so a body whose aggregation reads a table that is not an
ancestor of its last table gets the same emit error. `d3727cf994d` made a
body with a lookup beside its path run (cb-5, cb-6).

**Change (written 2026-12-11).** Call
`chainForAggregation(scope->join_plan)` between
`promote_left_to_inner_for_where(*scope)` (:11226) and
`assign_child_index_bounds(*scope)` (:11229) when the body aggregates,
has more than two tables and has a real table for root (not a CTE scan:
there `a05add5ac3d` sends no NULL rows for a LEFT lookup in the middle,
and no block test moves an op). A body's linked values are registered after
`compile()` (`build_cte_linked_projections`, :7543), so their order needs
no change. G1 (§4.1) covers bodies the same way; its message for a body
no longer says that a body is not chained. Unchanged: a scan below a
CTE scan root stays refused (`validate_cte_execution_shapes`).
`chainForAggregation` now makes the moves of every phase (1a, 2(a)-(c),
3), so a body gets all of them.

Risk: no block test ran a chain in a body. In a body every real table is
`T_CTE_SCAN`, the tables above the last one return their rows to DBSPJ
(`T_CTE_INDIRECT_FEED`), CTE lookups go one per row, and the body's scans
are started by the CTE scheduling, not by DBTC. One block test had a
body of three tables (`testCteNdbApi` Test 14: a scan, a CTE lookup, a
lookup keyed from it), none with a key from two levels up or a scan below
another table.

**Block tests, written 2026-12-11**:
`testCteNdbApiOuterJoin` 23-29, each move as the body of a CTE that the
main query scans (`scanCte`). The body's scan of `oj_bt_parent` (3000
rows, batches of 64) is the root; every op is pinned below the one
before it, the keys of the moved ones come from the root, and the leaf
groups by `p.cls` and reads every table above it (COUNT and SUM of three
values). d and e are lookups of `oj_bt_src`, s an equality scan of a new
ordered index on its `grp` (two rows a key below 500, none above), m a
lookup of cte0:
- Test 23, 1a: `p -> d(p.ref) -> e(p.id)`;
- Test 24, 2(a): `p -> d(p.id) -> s(p.ref)`;
- Test 25, 2(b): `p -> s(p.ref) -> e(p.id)`;
- Test 26, 2(c): `p -> s1(p.ref) -> s2(p.id)`;
- Test 27: `p -> s -> e (LEFT) -> f (LEFT, keyed from e)`, the NULL rows
  of a LEFT lookup in the middle below a scan, from DBSPJ's sweep;
- Test 28, 3: `p -> m(p.ref) -> e(p.id)`;
- Test 29, 3 second half: `p -> d(p.id) -> m(p.ref)`.
Each but Test 27 with the leaf INNER and LEFT. The expected results are
computed from the data.

The first run failed in the test (`6bb09774a6e`: the body's scan is not
operation 0, each CTE body follows an operation of its own). The second
run passed Tests 24, 26 and 29 and failed 23, 25, 27 and 28 with the
LEFT leaf: the NULL-extended rows of a LEFT lookup of a real table in a
CTE body were missing, the rows it matched were right. Two DBSPJ faults,
both there without chaining:
- `lookup_send` set `OuterJoinAggFlag` only for the main query's
  aggregation leaf, so for a LEFT lookup as a body's last table DBLQH
  answered a key without a row with LQHKEYREF instead of feeding a
  NULL-extended row (Tests 23, 25, 28). Fixed in `0e57668030a`, as
  `scanFrag_send` does for a body's scans (S-6b);
- `validateAggregateFlags` marked only the ancestors of the main
  query's leaves `T_AGGREGATE_ANCESTOR`, in its `RT_AGGREGATE` branch,
  so the sweep that sends the NULL rows of a LEFT lookup in the middle
  (`handleAggAncestorComplete`) never ran in a body (Test 27). Fixed in
  `a05add5ac3d`: the ancestors of a body's leaf are marked and the
  nearest scan ancestor of a LEFT one tracks matches, for a body whose
  root is a fragment scan.
RonSQL makes both shapes in a CTE body today (`t LEFT JOIN d ON d.pk =
t.x`, and `t LEFT JOIN c ... LEFT JOIN n ON n.k = c.k`), which no MTR
case had: `body_joins.inc` J21-J23 compare them with mysqld (a key
without a row at the last table, and a key without a row and a NULL key
in the middle). Not yet rerun.

**MTR** (written 2026-12-11; sa-40 to sa-48 passed 2026-12-12, cb-5 to
cb-7 not yet run), value compares with pins on
the body's plan, the expected rows computed from the data:
- `body_star_agg.inc` sa-40 to sa-48, one move of each phase in a body:
  sa-40 (was the rejection sa-P7, sa-21's tables in a body) nation below
  the scan of orders (2(b)); sa-41 a lookup on the nullable `o_clerk`
  below a lookup (1a); sa-42 a LEFT lookup with keys without a row below
  a lookup (1a); sa-43 the scan of orders below nation (2(a), sa-8);
  sa-44 a LEFT scan of orders by `o_clerk` below nation (2(a)); sa-45
  sa_evt below the scan of orders (2(c), sa-24); sa-46 nation below a CTE
  lookup and sa-47 a CTE lookup below nation (3); sa-48 a LEFT lookup
  moved below a scan with a LEFT lookup keyed from it (Test 27);
- `spj_cte_lookup_beside_chain`: in cb-5 and cb-6 c3 now hangs below c2
  (re-pinned, retitled), and cb-7 keeps a filtered lookup beside a
  body's path, as cb-5 had it before: c3 cannot move below the LEFT
  lookup c2 written before it, and nation, keyed from c2, is the last
  table (60 rows of x, 300 orders, as cb-5).
No other recorded body plan changes (a replay of the walk over the
printed plans), and sa-P7 was the only refusal of a body.

**CTE scan roots.** Phase 4 leaves a body with a CTE scan for root
unchained. Under a CTE scan only lookups can move (a scan below a CTE
scan is refused), and an INNER-only chain there would be low risk; the
gap was the NULL-extended rows of a LEFT lookup in the middle:
- `Dbspj::handleAggAncestorComplete` read `m_scanFrag_data` of the
  lookup's nearest scan ancestor to decide when to sweep.  For a CTE
  scan that member holds `m_cteScan_data` (a union in `TreeNode`):
  `m_frags_complete` is the low half of the CTE id, `m_fragCount` the
  four flags of the first part's slot.  Between batches of a scan of
  CTE 0 both are 0, the scan counted as complete and the sweep ran
  after each batch, which is what it should do; for a scan of another
  CTE they differ, the sweep waited for the scan's completed bit, which
  a CTE scan sets only after its last batch, and the rows of the earlier
  batches were released unswept.  `handleAggScanBatchComplete` read the
  same fields, and the batch cap for an outer-joined scan leaf read a
  `ScanFragReq` pointer from them and wrote through it;
- the sweep of such a lookup ran only when the lookup itself completed:
  when an INNER lookup above it answered last, for rows it found nothing
  for, its completion did not reach the sweep (`handleTreeNodeComplete`
  reports only once every predecessor is complete, the CTE scan among
  them), and nothing swept that batch;
- `a05add5ac3d` marked the ancestors of a body's leaf only when the
  body's root was a fragment scan.
The main query marks its ancestors whatever its root, so a main query
such as `FROM cte LEFT JOIN t ON t.k = cte.x LEFT JOIN u ON u.k = t.y`
reached that sweep, without chaining; the same in a body lost the NULL
rows.  A LEFT lookup as the last table is not affected: it gets its NULL
rows from DBLQH (`0e57668030a` for a body).

Block tests `testCteNdbApiOuterJoin` 30-33, run 2026-12-11: 30, 31 and
32 passed, 33 lost the 250 NULL-extended rows of each class (125 of 375
rows).  The CTE scanned is pcte (`oj_bt_parent` grouped by `id`, 3000
rows, batches of 990 on the one data node of the suites, so the CTE
id 0 case above); x is the lookup of `oj_bt_parent` on `m.grp`, which
gives the GROUP BY column; e and f are lookups of `oj_bt_src`:
- Test 30: `m -> x -> e(m.grp)`, e moved below x, INNER and LEFT, the
  main query aggregating;
- Test 31: `m -> x -> e (LEFT) -> f (LEFT, keyed from e)`, a LEFT lookup
  in the middle below the CTE scan, the main query aggregating;
- Tests 32 and 33: the same in the body of a second CTE whose root is the
  CTE scan.

The fix in DBSPJ, `ac5180ca7ed`, 2026-12-11; Tests 30-33 pass with it:
- a CTE scan ancestor has its batch when it has no batch outstanding
  (`CteScanData::m_outstanding == 0`), in `handleAggAncestorComplete`
  and `handleAggScanBatchComplete`; the batch cap is for fragment scans
  only;
- `handleAggCteScanBatchComplete`, called from `batchComplete` while
  nothing is outstanding, sweeps the outer-joined lookups below each CTE
  scan of the aggregation before `cleanupBatch` releases the batch's
  rows, and before a CTE body reports that it is done; when it sends
  NULL rows the request waits for them and comes back, and the rows that
  got theirs are marked;
- the marks of `a05add5ac3d` are made for a body whose root is any scan.
Tests for the fix, written 2026-12-11, passed 2026-12-12 (34-37 after
a fix of the test itself, `0e86e0bed81`):
- `testCteNdbApiOuterJoin` 34 and 35: the trees of Tests 30-33 where the
  CTE scan reads CTE 1, a copy of pcte made by a scan of CTE 0, in the
  main query and in the body of CTE 2.  Before the fix the sweep took a
  scan of CTE 1 as unfinished until its end;
- 36 and 37: x has a filter (`ref < 500`) and drops rows, so an INNER
  lookup above e misses, reading CTE 0 and CTE 1; class 7 has no group;
- MTR bs-13 to bs-18 in `batch_size_cte_scan_cases.inc`
  (`ronsql_cte_dd_batch_size` with the NDB API's batch of at most 256
  and with DBSPJ's, and `ronsql_cte_dd_batch_size_break` with a
  real-time break after every group; all topologies): a LEFT lookup of
  supplier in the middle below a scan of a CTE of 1500 groups, a scan
  of the statement's second CTE, and an INNER lookup of supplier that
  drops rows before a LEFT lookup of customer on the nullable o_clerk;
  each in the main query (bs-13 to bs-15, chained below the CTE scan)
  and in a CTE body (bs-16 to bs-18, not chained: supplier beside
  customer).  The aggregation reads the CTE's column too, also in the
  NULL-extended rows.

bs-18 returned no row on its first run (2026-12-11), with INNER joins
only too.  In the body, which is not chained, supplier is an INNER
lookup beside the path to the aggregation leaf that reads nothing, and
DBSPJ starts customer from its rows.  parseDA gave such a lookup a
read of its correlation (`aggInnerLookupWithoutReads`) only in an
aggregating main query: in the body its rows were dropped as
unexpected (execTRANSID_AI), customer never ran, and the CTE was
empty.  Fixed the same day (`1606d0e7cf6`): a lookup in a CTE body
gets the read too.  MTR bs-19 (bs-18 with INNER joins only) and bs-20
(an INNER lookup beside the INNER aggregation leaf) written then;
passed 2026-12-12, after the rule below changed their trees.

**The rule for a body with a CTE scan for root (written and tested
2026-12-12, `71a743ee636`).** `build_cte_scopes` chains every
aggregating body of more than two tables, whatever its root. Under a CTE scan only lookups move:
a scan there is refused (`validate_cte_execution_shapes`), and a CTE
lookup does not move (`isChainableCteLookup`). A lookup can move below
INNER lookups (1a) and below an INNER CTE lookup (3), which goes one
per row below a CTE scan. When the body's WHERE binds the CTE's key,
the root becomes a lookupCte at emit (`decide_root_access`), with
INNER joins only (F19). DBSPJ needs nothing new: Tests 32, 33, 35 and
37 run such a body chained (e moved below x), with the fixes
`ac5180ca7ed` and `1606d0e7cf6`. Of the recorded MTR cases, only the
bodies of bs-18 to bs-20 change (a replay of the walk over every body
with a CTE for root and two joins or more; no recorded EXPLAIN prints
such a body, and no recorded refusal is one). MTR:
- bs-18 to bs-20 pin the chained trees: customer, keyed from orders,
  below supplier, so bs-18 is bs-15 in a body;
- bs-21 keeps the tree bs-18 had: customer written before supplier,
  which cannot move below the LEFT customer and stays beside the path
  to the leaf, reading nothing, and DBSPJ starts customer from its rows
  (the parseDA fault);
- sa-49: a body whose WHERE binds the key of the CTE it reads, its
  root a lookupCte, and customer moved below supplier, INNER joins only;
- sa-50: customer moved below the lookup of the CTE oc in a body that
  scans the CTE a (a move of Phase 3 below a CTE scan, which no block
  test runs; the main query has made it since Phase 3).
No new block test. The expected rows are computed from the data.

### 4.7 Phase 5: join reordering (a decision)

`plan()` keeps the FROM order and makes the last table the leaf
(QueryPlanner.cpp:579); chaining only re-parents. The one exception is the
partial-key CTE root rewrite (`maybe_rewrite_partial_key_cte_root`,
RonSQLPreparer.cpp:3204, `cte_finish_index_hints.md`). A join optimizer
was deferred by the maintainer on 2026-12-03. Phases 2(b) and 2(c) make
more orders legal, with very different costs (Q10: 35.54 against
103.99 ms), which strengthens the case for letting the planner put
fan-out scans last and filtering lookups first. EXPLAIN would have to show
the order it chose.

### 4.8 Related: fanout tables

Phases 2(b) and 2(c) together with `partition_hash_fanout_join_plan.md`
(pruned child scans on fanout tables) make entity-centric stars cheap:
`entity → events` reads only the fragments that hold the entity's rows.
That work is tracked there.

## 5. Order of work and decisions

1. §4.1 probes and the §4.2 block test. Done 2026-12-10: both faults
   confirmed.
2. G1 and the DBSPJ refusal (§4.1), the fix of §4.2 and the fix of the
   lookup that reads nothing (§4.1, X1). Done and tested 2026-12-10.
3. Phase 2(b): block tests E1-E3, then the RonSQL rule. Done and
   tested 2026-12-10 with decision (a), with the fourth fault fixed
   (§4.3).
4. Phase 2(c): block tests F1-F4, then the rule. Done and tested
   2026-12-10.
5. Phase 3: block tests 14-17 passed 2026-12-10 after the DBSPJ fix
   `1688adcbaa1`; the first half of the rule (a lookup moves below an
   INNER CTE lookup) written the same day, tested 2026-12-11; block tests
   18-22 passed 2026-12-11, the second half (a CTE lookup that moves)
   written and tested the same day.
6. Phase 4: block tests 23-29 written 2026-12-11; they found two DBSPJ
   faults in the LEFT lookups of a CTE body, fixed the same day
   (`0e57668030a`, `a05add5ac3d`, MTR J21-J23 not yet run), block tests
   23-29 pass 2026-12-12; the rule and its MTR cases written the same
   day, sa-40 to sa-48 passed 2026-12-12, cb-5 to cb-7 not yet run.
   Then CTE scan roots: block tests 30-33 ran 2026-12-11, 33 failed; the sweep and
   the marks fixed the same day (`ac5180ca7ed`), 30-33 pass; block tests
   34-37 and MTR bs-13 to bs-18 written the same day; bs-18 found a
   fault of parseDA (an INNER lookup without reads in a CTE body),
   fixed (`1606d0e7cf6`), with MTR bs-19 and bs-20; block tests 34-37
   pass 2026-12-12 after a fix of the test (`0e86e0bed81`); the rule for
   a body with a CTE scan for root written and tested 2026-12-12
   (`71a743ee636`), with MTR bs-18 to bs-21, sa-49 and sa-50.
7. Phase 5 when decided.

Decisions made:
- §4.3: every lookup the rule allows moves below a scan, (a)
  (2026-12-10).

Decisions needed:
- §4.7: whether RonSQL may reorder joins.
