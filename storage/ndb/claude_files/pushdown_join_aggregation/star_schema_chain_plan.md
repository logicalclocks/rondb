# Star and snowflake schemas in RonSQL aggregation (TPC-H Q9)

Status: PLAN, 2026-11-27. Phase 1a is committed (2026-11-27) and its
tests are recorded (`23fbf1853b1`, 2026-11-30). The phases after it are on
hold: the maintainer decided not to change the handling of star schemas
for now. Decided 2026-11-27:
DBSPJ keeps executing stars as it does today; no parallel dimension group
(§4.1).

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

### Phase 1b

sa-P3, sa-P4 and sa-P5 are the §1.1 probes as value compares. Each one
that G1 covers becomes a G1 rejection pin, and Phase 2 turns it into a
value compare.
