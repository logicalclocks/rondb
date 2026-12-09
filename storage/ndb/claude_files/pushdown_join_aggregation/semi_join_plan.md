# EXISTS as a semi-join pushed with the aggregation

Status: design approved 2026-12-08 with S7 included and the block tests
added to testExistenceJoinAgg; implemented and tested the same day: all
tests passed (section 8), Q4 measured (section 9).  Branch
`RONDB-1124-semi-join`, on top of `RONDB-1124-ronsql-fixes` as it was in
the clone ronsql_fix1 (27616875d5d).

## 1. Goal

TPC-H Q4 as written:

```sql
SELECT o_orderpriority, COUNT(*) AS order_count
FROM orders
WHERE o_orderdate >= DATE '1993-07-01'
  AND o_orderdate < DATE '1993-07-01' + INTERVAL '3' MONTH
  AND EXISTS (SELECT * FROM lineitem
              WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)
GROUP BY o_orderpriority ORDER BY o_orderpriority;
```

Today the EXISTS is a key list: the subquery runs first as its own
statement and may return at most 1000 keys, so the official text fails, and
the registry runs a rewrite (a CTE grouped by order, regrouped by priority).

With the EXISTS as a semi-join the official text runs: orders through
`idx_orders_orderdate`, lineitem as the last joined table, an index scan on
`l_orderkey` that ends each range at its first matching row and gives that
row to the aggregation.

Measured 2026-12-08 (release build, scale factor 0.2, 2 data nodes, 4
partitions per table, 1 client thread, `.bench_ronsql @file 1 200`):

| Statement | Throughput | Per query |
|---|---|---|
| registry rewrite (`q4_current`) | 73.8/s | 13.55 ms |
| NOT EXISTS anti-join (`q4_not_exists`), the same probes | 118/s | 8.47 ms |

The anti-join does the same work as the semi-join will: 11.4k probes into
lineitem, each pruned to one partition, each ended at the first late line.
It counts the ~1k orders without a late line through one
JOIN_AGG_NULL_ROW_REQ each; the semi-join aggregates the first row of the
~10.4k others in DBTUP, with no signal. Expected Q4: about 8.5 ms, 37% less.

## 2. Why only when each key goes to one fragment

A first-match scan ends each range (one parent row) at the first row that
passes its filter, in each fragment it scans. When the inner table is
partitioned by the correlation columns, the range of a parent row is sent
to one fragment only (DBSPJ prune pattern), so that fragment finds at most
one first row: the aggregation gets exactly one row per parent row with a
match. That is the semi-join.

When the inner table is not partitioned by them, every fragment gets every
range and each fragment with a match gives its own first row: the parent is
aggregated once per such fragment. That is wrong, so v1 refuses it in three
places (RonSQL does not emit it, the API refuses it, DBSPJ refuses it).
Doing it right needs existence decided in DBSPJ from the per-range match
bitmask, as the anti-join does, plus one aggregation feed per matched
parent; that is also where the "Dynamic First Match" thesis idea fits
(drop matched keys between fragment rounds). Not in v1.

For Q4 with `.load_tpch`, lineitem is partitioned by `l_orderkey`
(`tpchPartitionKeys`), so Q4 qualifies. On default partitioning (hash of
the whole primary key) it does not, and keeps the key list.

## 3. What exists

- RONDB-1167 (`f3a683ce22c`): `not_exists_as_anti_join()` in
  RonSQLPreparer.cpp (~8479) turns a NOT EXISTS into
  `JoinClause::ANTI_JOIN`, the last joined table of an aggregating
  single-table statement; emitted as `MatchNullOnly`; DBSPJ T_ANTI_JOIN +
  the existence flag; DBLQH ends a range at its first row; DBTUP does not
  aggregate the row; API error 4577 and gate
  `ndbd_support_existence_join_agg()` (26.10.1).
- DBSPJ sends a first-match flag for any NI_FIRST_MATCH leaf
  (`ScanFragReq::setFirstMatchFlag`, DbspjMain.cpp scanFrag_build), and
  DBLQH ends the range at the first row (`last_row |= m_first_match_flag`,
  DblqhMain.cpp scanTupkeyConfLab). A first-match leaf that is an
  aggregation leaf gets no T_REDUCE_KEYS (DbspjMain.cpp:3611,
  `!aggregateLeaf`).
- A first-match aggregation leaf has never run: mysqld refuses semi- and
  anti-joins with a pushed aggregation (ha_ndbcluster_push_agg.cc:1840),
  RonSQL has no semi-join (QueryPlanner.hpp: "T-20: no SEMI_JOIN").

## 4. Changes

### S1 DBLQH: the release counter at the end of a first-match range

RONDB-1167 found that a join aggregation scan counts no row in its batch,
so at the first row of a range `scanReleaseCounter = rows + 1` makes
`scanLockReleasedLab` take the batch as ended: SCAN_FRAGCONF goes out and
the SCAN_NEXTREQ after it ends the scan with its other ranges unread. The
fix there (DblqhMain.cpp, the `m_join_agg_existence && readCommitted`
branch, sets the counter to the batch size) is limited to the existence
leaf. A first-match join aggregation scan has the same problem: extend the
condition to `(m_join_agg_existence || (m_first_match_flag && <join
aggregation scan>)) && readCommitted`.

To settle while implementing: the exact predicate for "join aggregation
scan" in the scan record (`m_join_agg_state_key != RNIL` may not hold under
the identity addressing of RONDB-1120 P3; use whatever DBTUP's
`handleJoinAggRow` keys on).

### S2 DBSPJ: refuse a first-match aggregation leaf that is not pruned

In `appendTreeNode()` beside the T_REDUCE_KEYS decision (DbspjMain.cpp
~3596): a scan leaf with T_AGGREGATE_LEAF and T_FIRST_MATCH and not
T_ANTI_JOIN must have T_CONST_PRUNE, or T_PRUNE_PATTERN without
T_PRUNE_INTERVAL (a fanout interval spans several fragments). Otherwise the
request fails with a new `DbspjErr::UnprunedFirstMatchAggLeaf` (20025,
ndberror.cpp, AE). The bits come from the API, so this is a refusal, never
a crash (data_node_security tiered policy). A table with one fragment that
DIH later turns into T_CONST_PRUNE (scanFrag_prepare) is refused at build
time if the API sent no prune pattern; the API does not send one either
(S3), so they agree.

### S3 NDB API: refuse what the data nodes cannot do

- `NdbQueryIndexScanOperationDefImpl::appendPrunePattern()` records whether
  it gave the scan a prune pattern to one fragment (SF_PRUNE_PATTERN
  without SF_PRUNE_INTERVAL) in a new member, e.g. `m_prunedToOneFragment`.
- `NdbQueryImpl::prepareAggregation()`, beside the 4577 check: an
  aggregation leaf with `MatchFirst` and without `MatchNullOnly` must be a
  lookup (at most one row, nothing to refuse) or an ordered index scan with
  `m_prunedToOneFragment`, and every data node must have
  `ndbd_support_semi_join_agg()`; otherwise new error 4581 "A first-match
  (MatchFirst) aggregation leaf must be an index scan pruned to one
  fragment and can only work with version >= 26.10.1".
- The semi-join is `setMatchType(MatchNonNull)` then
  `setMatchType(MatchFirst)` (the setter ORs): NI_INNER_JOIN + NI_FIRST_MATCH,
  so the leaf is T_INNER_JOIN (no OuterJoinAgg word, no NULL rows) and
  T_FIRST_MATCH. `MatchFirst` alone would make it an outer-joined leaf.
- ndb_version.h.in: `NDBD_SEMI_JOIN_AGG_MIN_VERSION` 26.10.1 and
  `ndbd_support_semi_join_agg()`: older data nodes lack S1 and S2.

### S4 RonSQL: EXISTS as a semi-join

- `decorrelate_exists()`: for an EXISTS (not NOT EXISTS) conjunct, try
  `exists_as_semi_join()` before the key list.
- The gate is the anti-join's (`not_exists_as_anti_join()`): aggregate
  statement over one stored table, no WITH, no joins, no SELECT
  subqueries; correlation equalities are the leading columns of an ordered
  index of the inner table (`selectJoinKey() == KEY_ORDERED_INDEX`, all
  keys chosen); other subquery conditions name the inner table only; no
  unqualified outer column name that the inner table also has. Factor the
  shared part into one function with the join type as a parameter instead
  of a copy.
- Extra for the semi-join: every partition key column of the inner table
  (`Column::getPartitionKey()`) is one of the correlation columns, and
  `Table::getPartitionHashFanout() <= 1`; and
  `ndbd_support_semi_join_agg()`.
- One EXISTS or NOT EXISTS per statement becomes a join (both set
  `ast.joins`); any other keeps the key list.
- `JoinClause::SEMI_JOIN` (RonSQLCommon.hpp). In QueryPlanner it becomes an
  INNER JoinOp with a new `first_match` flag, not a fourth MatchType: every
  place that treats INNER keeps doing so (many checks compare with
  `JoinOp::INNER`), and only `emit_child_ops()` (adds MatchFirst) and the
  EXPLAIN join plan (`[SEMI]`) look at the flag.
- EXPLAIN note like the anti-join's: "EXISTS on 'lineitem' runs as a
  semi-join: an index scan of 'lineitem' as the last joined table that ends
  each range at its first matching row, pruned to one partition per key."
- `m_semi_join_exists` like `m_anti_join_exists`.

### S5 Tests

- Block test (`testExistenceJoinAgg.cpp` gets the semi-join, or a new
  `testSemiJoinAgg.cpp` with ndb_push_agg and ndb_push_agg_jit wrappers):
  the existing ej_cust/ej_ord shape with ej_ord partitioned by its
  correlation column; EXISTS counts per group compared with MySQL; more
  parents than one batch of ranges (6000 > 4096) and parents with 30
  matches, which is what the S1 bug loses; a filter on the leaf; refusal
  4581 for an ej_ord partitioned by its primary key (unpruned) and for a
  data node version below the gate is not testable, skip.
- DBSPJ refusal (S2): a raw QueryTree with an unpruned first-match
  aggregation leaf in testSpjMalformed (next free P-number), expecting
  20025 and a live data node.
- MTR `ronsql.ronsql_exists_join`, the twin of `ronsql_not_exists_join`,
  compared with mysqld (ronsql_check.inc), inner table
  `PARTITION BY KEY(<correlation column>)`, 2000 keys (twice the key
  list): ex-1 Q4 as written on the test's tables; GROUP BY / no GROUP BY;
  a subquery condition against a constant and column against column (Q4's
  `l_commitdate < l_receiptdate`); a WHERE on the outer table beside the
  EXISTS; HAVING, ORDER BY, LIMIT; a condition no inner row passes (empty
  result); two correlation columns; NULL correlation values; EXPLAIN pins
  `[SEMI]` and the note; key-list fallbacks with fewer than 1000 keys for an
  inner table partitioned otherwise and for a correlation column without
  an ordered index. `ronsql_jit` mirror via
  `perl suite/ronsql/mirrors/ronsql_mirrors.pl --write`.

### S6 Registry and docs

- `tpch_queries.go` Q4: the official text runs (drop Blockers, Missing and
  the Rewritten form; Note says it is a semi-join pushed with the
  aggregation and needs lineitem partitioned by `l_orderkey` and data nodes
  of 26.10.1).
- `ronsql_cli_benchmarks.md` (Q4 section, the forms RonSQL runs),
  `ronsql_parser_review_plan.md` (as RONDB-1167 did), this directory's
  CLAUDE.md index, rondb-docs if the RonSQL chapter lists EXISTS.

### S7 (optional) EXISTS on a whole primary or unique key

When the correlation columns are a whole primary or unique key of the inner
table, the subquery matches at most one row per outer row, so a plain INNER
lookup join is the semi-join: no first-match, no kernel change, no gate
beyond today's. The anti-join gate refuses this case (a lookup leaf would
aggregate the row it finds); for EXISTS it is the easy case. Small, but not
needed for Q4: include only if wanted.

## 5. Not in v1

- An EXISTS whose inner table is not partitioned by the correlation columns
  (needs DBSPJ-side existence from the match bitmask; with it the thesis
  idea of a small first fragment round).
- EXISTS in non-aggregating statements, in CTE bodies, or with joins in the
  main statement; more than one EXISTS/NOT EXISTS as joins.
- Correlation conditions other than equalities (Q21's
  `l2.l_suppkey <> l1.l_suppkey` keeps the key list).
- mysqld (ha_ndbcluster_push_agg.cc still refuses semi-joins with a pushed
  aggregation).

## 6. Watch items

- S1 predicate under identity addressing (above).
- Online reorganisation: during a partition reorg a pruned scan reads the
  fragment the hash map gives, as any pushed inner join does; the
  semi-join adds nothing there.
- DBSPJ starts the leaf's first batch on 1 fragment and then the rest
  (scanFrag_parallelism without statistics, m_rootFragCnt 1 for aggregate
  requests). With pruning each fragment gets its own keys, so this only
  costs a round in the first batch, as for any pruned child scan today.

## 7. Verification (the maintainer runs these)

Build: data nodes, the NDB API library, RDRS (RonSQL), rondb-cli. Then:

```
./mtr --suite=ndb_push_agg testExistenceJoinAgg   # or testSemiJoinAgg
./mtr --suite=ndb_push_agg_jit testExistenceJoinAgg
./mtr --suite=ronsql ronsql_exists_join ronsql_not_exists_join
./mtr --suite=ronsql_jit ronsql_exists_join ronsql_not_exists_join
./mtr --suite=ndb_push_agg testSpjMalformed       # S2
./mtr --suite=ronsql --suite=ronsql_cte           # regression
./mtr --suite=ndb_opt join_pushdown_default       # DBLQH/DBSPJ first match
```

and in rondb-cli `.bench_tpch` Q4 official, expected about 8.5 ms at scale
factor 0.2.

## 8. Implementation (2026-12-08)

Deviations from the design above:
- S2 sits in `Dbspj::validateAggregateFlags()` (the loop over the main
  query's aggregation leaves), not in `appendTreeNode()`: that is where
  the build checks the aggregation bits, and it runs after every node is
  parsed (parseScanFrag sets the prune bits, parseDA T_FIRST_MATCH).  A
  constant prune key on a fanout table sets T_CONST_PRUNE and
  T_PRUNE_INTERVAL and scans the whole interval, so the test is "pruned
  (constant or pattern) and not an interval".
- S1's predicate for a join aggregation scan is
  `m_join_agg_state_key != RNIL`, the one `scanTupkeyConfLab` already uses
  to count no row of such a scan in the batch (and DBTUP's
  `handleJoinAggRow` dispatch).
- S3: `NdbQueryOperationDefImpl::isPrunedToOneFragment()`, set by
  `appendPrunePattern()` when it appends SF_PRUNE_PATTERN without
  SF_PRUNE_INTERVAL.
- S4: `not_exists_as_anti_join()` is now `exists_as_join(..., negated)`;
  the semi-join's extra checks are `exists_key_prunes()` (every
  partition key column among the correlation columns, no fanout) and the
  gate.  For NOT EXISTS the function does what it did.
- S5: testExistenceJoinAgg Tests 7-12 (table ej_ord_p, partitioned by
  cust; Test 12 the unpruned leaf on ej_ord, error 4581);
  testSpjMalformed P-63 (two controls, then the unpruned first-match
  leaf, SCAN_TABREF 20025), MTR ndb_spj.test_spj_malformed_p63;
  ronsql.ronsql_exists_join ex-1 .. ex-12 and its ronsql_jit mirror
  (written by ronsql_mirrors.pl --write with the default fallback delta
  0).  All result files are hand-written: the ronsql_exists_join rows
  come from a script that builds the test's data by its rules.
- S6: Q4's registry entry has Original = the official text and no
  Rewritten form.  ronsql_cli_benchmarks.md (form table, counts, Q4
  section), ronsql_parser_review_plan.md (RONDB-1167 step 4).
- S7 is in: an EXISTS on a whole primary key or unique index becomes a
  JoinClause::INNER_JOIN (lookup), EXPLAIN says "runs as an inner join".

Files: DblqhMain.cpp, DbspjMain.cpp, DbspjErr.hpp, ndb_version.h.in,
NdbQueryBuilder.cpp, NdbQueryBuilderImpl.hpp, NdbQueryOperation.cpp,
ndberror.cpp, RonSQLCommon.hpp, QueryPlanner.hpp/.cpp,
RonSQLPreparer.hpp/.cpp, testExistenceJoinAgg.cpp, testSpjMalformed.cpp,
tpch_queries.go, the MTR files above.

The base moved twice before the tests ran: from RONDB-1124-ronsql-fixes
as it was in rondb_2610_main (db6d40fbe16, 2026-12-03) to the branch in
the clone ronsql_fix1 (39869c6a582, then 27616875d5d), whose error
numbers had moved on: the new errors are DbspjErr 20025
(UnprunedFirstMatchAggLeaf) and API error 4581, not 20024 and 4578.

Tests, all passed 2026-12-08 (debug build): the suites ronsql and
ronsql_cte; ronsql_jit.ronsql_exists_join, whose JIT fallback delta is 0
(the DATE comparison of ex-1 compiles); ndb_push_agg and
ndb_push_agg_jit testExistenceJoinAgg; ndb_spj.test_spj_malformed_p63;
the TPCH Go tests of rondb-cli.

## 9. Measured

Scale factor 0.2, release build, 2 data nodes, `.bench_tpch all q4`
(1 thread), 2026-12-08:

| Q4 | RonSQL | MySQL |
|---|---|---|
| official text, EXISTS as the semi-join | 8.20 ms (p95 9.69) | 12.90 ms (p95 13.66), the official text |
| the CTE rewrite, same base without the semi-join | about 12 ms | about 23 ms, the rewrite |

RonSQL is 1.57x faster than MySQL on the official text, and 32 % faster
than with the rewrite, where the NOT EXISTS stand-in (section 1) had
predicted 37 %.  On the stale base (db6d40fbe16) every figure was higher,
MySQL's official Q4 too (36.9 ms): the base was missing the kernel work
of 2026-12-03 to 12-08 (PARALLEL_SCANS, the batch of a scan whose rows
stay in the data nodes, the scheduler round).  In one sitting on that base
the semi-join and the NOT EXISTS anti-join took the same time, about
14 ms each, so the about 9k more rows the semi-join
aggregates cost nothing measurable.
