# RonSQL 26.10.2: the work left before the release (RONDB-1124)

Status: plan, scope decided by the maintainer on 2026-12-12. Nothing is
implemented yet.

The scope follows a read-only analysis made on 2026-12-12 of five areas:
- a scan below a CTE scan, in the kernel and in RonSQL and the NDB API;
- the value of supporting it;
- gaps in the SQL that RonSQL accepts;
- gaps in how RonSQL runs in production.

The work:

| Step | What | Where | Size |
|---|---|---|---|
| B1 | Route the rows of a join aggregation through DBTC while the API is not connected to the data node | DBLQH | 2-3 days |
| B3 | Do not retry an out-of-memory error ten times | RonSQL, RDRS | 1-2 days |
| B4 | Stop the statement once its response passes `MaxRespSize` | RonSQL | 2 days |
| A1 | A CTE scan reports the end of each batch, so that an index scan below it runs for every batch | DBSPJ | 1-2 days, tests 3-5 days |
| A2 | RonSQL accepts an INNER index scan below a CTE scan, from data node version 26.10.2 | RonSQL | 2-3 days, tests 3-5 days |
| A3 | The same for a LEFT index scan | DBSPJ, RonSQL | 3-5 days |
| B2 | Statement deadline, cancellation (K1 and the close check of K3; K2 later), client disconnect | NDB API, RonSQL, RDRS, DBTC, DBLQH | about 2 weeks (§B2) |
| D | User documentation in rondb-docs, when everything else is done | rondb-docs | 2-3 days |

**Order.**
- B1, B3 and B4 are small and independent, so they come first.
- A1 to A3 come next, in that order.
- B2 comes after them.
- D is last.

**How each step is done.** Each step is a patch in a worktree, shown as a
diff and committed on approval. The maintainer runs the builds and the
tests.

**Not in this version** (decided 2026-12-12):
- **A table scan below a CTE scan.** No scan child without a linked key
  exists anywhere in NDB:
  - the NDB API takes `scanTable` only as a root (NdbQueryBuilder.cpp,
    `scanTable`);
  - DBSPJ refuses a child scan with no key;
  - the planner refuses a join with no usable index for any parent
    (QueryPlanner.cpp, "No suitable index for join columns").

  This is not specific to CTEs.
- **A CTE scanned below a scan or below another CTE scan**, that is, a CTE
  joined on part of its GROUP BY key or on columns that are not in it.
  - There is no primitive for it: `scanCte` takes no key, and
    `cte_scan_build` refuses a CTE scan with a parent.
  - The groups are spread over the owner nodes by a hash of the full GROUP
    BY key (`cte_owner_list.md`), so each parent row would have to scan
    every owner. The cost would be parent rows × groups: about 12 s of CPU
    for 10^4 × 10^4, against milliseconds for the rewrite "group the CTE by
    the join columns only".
  - The I.16b/c rewrite (`maybe_rewrite_partial_key_cte_root`) already
    turns the main case, an INNER partial-key join from the real root, into
    shape A.
  - The refusals stay.
- **Join reordering**: none in this version
  (`star_schema_chain_plan.md` §4.7; Phase 5 was skipped).
- **The 1000-value cap of an IN subquery** (RonSQLPreparer.cpp, "IN-subquery
  returned more than 1000 values"): waits.
- The other gaps the analysis found are listed in the appendix.

## A. An index scan below a CTE scan

The shape is a real table joined below a CTE scan on columns that are not
its primary key or a unique key, so it is read by an ordered index scan for
each CTE row:

```sql
WITH pc AS (SELECT o_custkey AS k, COUNT(*) AS cnt
            FROM orders GROUP BY o_custkey HAVING COUNT(*) > 10)
SELECT pc.k, SUM(o.o_totalprice)
FROM pc JOIN orders AS o ON o.o_custkey = pc.k
GROUP BY pc.k;
```

**Refused today.** `RonSQLPreparer::validate_cte_execution_shapes` refuses
it in the main query and in every CTE body with one of two messages:
- "A scan below a CTE scan is not supported";
- "Partial CTE lookup key not supported", for the root that the I.16b/c
  rewrite demotes.

**Why it was refused.** The refusal dates from finding F18 (RONDB-1121):
the fuzzer's aggregate over about 800 CTE rows lost 171 of its 400 groups.

**The value.**
- Hopsworks never emits the shape: its builder joins a child only on its
  full primary key.
- All 22 TPC-H queries run without it. Q21 could drop the five-table chain
  that it repeats in its second CTE.
- A developer writes it for "pick a few groups, then read their detail rows
  by a non-unique key". It wins over the accepted rewrite (the table as
  root, the CTE looked up on its full key) by about N / (G × p):
  - N is the rows of the table;
  - G is the rows of the CTE;
  - p is 1 when the bound covers the partition key of the child, and the
    number of fragments otherwise.

  Its worst case is that of the scan → index scan join of real tables
  that RonSQL already accepts.

### A.0 Why it lost rows (verified in the code, 2026-12-12)

The kernel path is not unfinished in general. One step is missing:
- A scan child only collects ranges per parent row (`scanFrag_parent_row`).
  It sends them when its parent reports the end of a batch:
  `reportAncestorsComplete` → `scanFrag_parent_batch_complete`
  (DbspjMain.cpp:16642).
- A CTE scan sets its completed bit only when every node slot is at
  EndOfData (`cte_scan_checkComplete`, :10691). `execCTE_SCAN_CONF` calls
  `handleTreeNodeComplete` only then (:10837). It never reports the end of
  a batch. The comment of `handleAggCteScanBatchComplete` (:13260) says so,
  and that sweep exists to work around it for outer-joined lookups.
- At each batch boundary, `cleanupBatch` (:5233) runs
  `scanFrag_parent_batch_cleanup` (:19087) on the scan child. That releases
  the ranges it collected but never sent.

So the child runs only for the last batch of the CTE scan. testCteNdbApi
Test 22 (scanCte + scanIndex, 5 rows, one batch) passes, and F18 (several
batches) lost rows. In a projection an INNER join loses rows; a LEFT join
would get false NULL-extended rows.

`cte_filter_phase_n1.md` (Phase N.1) is stale: it suspects the bound
format, the API or `P_ATTRINFO`. The NDB API builds the shape already
(Test 22), and no API change is needed.

### A1. DBSPJ: a CTE scan reports the end of each batch

**Status:** written 2026-12-12 (`Dbspj::cte_scan_finishBatch`,
`execCTE_SCAN_CONF`, the `feedsBlocks` cap in `setLocalBatchSizes`,
`ndbd_support_cte_scan_scan_child` at 26.10.2;
testCteNdbApiOuterJoin Tests 38 and 39); not yet built or tested.
The block tests use the 3000-group CTE of Tests 30-37 in batches of
64 rows, with the index scan below the lookup of the group's parent
row, in the main query and in a CTE body, reading CTE 0 or CTE 1,
and with an INNER lookup above it that drops rows.

**Changes in DbspjMain.cpp:**
1. **Report each batch.** When the last outstanding slot of a round
   finishes (`cte_scan_finishBatch`, `data.m_outstanding` reaches 0 with
   all rows in), set the node's bit in `m_completed_tree_nodes` and keep
   the node TN_ACTIVE.
   - TN_INACTIVE, `DEC_CNT_ACTIVE` and `m_cteScansComplete` stay for the
     real end in `cte_scan_checkComplete`.
   - The batch can end on the CONF or on the last row. In
     `execCTE_SCAN_CONF`, call `handleTreeNodeComplete` when the bit was
     set by this signal. When the last row comes after the CONF,
     `execTRANSID_AI` already calls it once the bit is set (:6302-6320).
   - Set the bit only once per batch: both paths must not report the same
     batch.
2. **NEXTREQ.** `cte_scan_execSCAN_NEXTREQ` already clears the bit for the
   next batch (:10775). Check that nothing else reads "the CTE scan's bit is
   set" as "the CTE scan is done". Grep for `m_completed_tree_nodes` tests
   of CTE nodes, `m_cteScansComplete` and `activeCteMask`.
3. **Aggregation ancestors.** For a CTE scan that is an aggregation
   ancestor (T_AGGREGATE_ANCESTOR), run `handleAggScanBatchComplete` at the
   end of each batch, as a fragment scan does (around :18535). Then decide
   whether the quiescence sweep `handleAggCteScanBatchComplete` (:13280,
   called at :4527) is still needed. Rows whose NULL row went out are
   marked, so running both sends nothing twice, but keep only one if the
   tests allow.
4. **Batch size.** Apply the `feedsBlocks` cap to the CTE branch of
   `setLocalBatchSizes` (around :3002-3020). Without it, a CTE batch raised
   to about 990 rows, each with a block of linked parameters for its range,
   can fail with error 874.
5. **Version.** Add a new data node version constant in
   `ndb_version.h.in`, for example `NDBD_CTE_SCAN_SCAN_CHILD_MIN_VERSION`
   `NDB_MAKE_VERSION(26, 10, 1)`, for A2.
6. **Stale doc.** Update the status of `cte_filter_phase_n1.md`: the cause,
   and that this plan replaces it.

**Block tests (testCteNdbApi, new numbers after the last one).** Start from
Test 22 and add these variants:
- a CTE of at least 1000 groups with a small `setBatchSize`, so that the
  CTE scan takes several batches;
- several parts per request: FRAGS_PER_WORKER > 1 and two or more owners;
- an aggregation leaf below the index scan, and a projection to the API;
- an INNER lookup beside the scan child, and a lookup below it;
- a CTE body that reads an earlier CTE through an index scan;
- string linked values (a VARCHAR index), and a parameter block near the
  `MaxScanAttrInfoWords` limit;
- the expected rows computed from the data.

Run them on 2 and 4 data nodes. LEFT and anti-join variants go with A3.

**Risks.**
- Completion is reported twice, by the CONF and by the last row, or not at
  all on the abort paths.
- Code assumes that a CTE scan's completed bit means the scan is done.
- A prune pattern built from CTE values has never run. The child's bound
  can be its partition key.

### A2. RonSQL: an INNER index scan below a CTE scan

**Status:** written 2026-12-12; not yet built or tested.
- `check_cte_execution_shape` (the lambda of `validate_cte_execution_shapes`
  as a member) accepts an INNER INDEX_SCAN below a CTE_SCAN root when
  `ndbd_support_cte_scan_scan_child`; the rest is refused as before,
  with the reason in the message (data nodes too old, or an outer or
  anti join).
- `cross_table_bound_op` leaves a comparison with a CTE output as a
  filter; the I.16a messages also advise grouping the CTE by the join
  columns.
- MTR: `ronsql_cte_partial_key` Tests 11-13 and two `ronsql_parser_cte`
  cases run; `ronsql_minmax_string` Test 4b restores the Phase N.1
  shape; new family `ronsql_cte_dd_cte_scan_index` (cx-1..12, five
  topologies and jit); bs-22 and bs-23 in the batch-size families; the
  fuzzer's `cte-partial-key` probe compares.
- Not done: the EXPLAIN line on the fragments an index scan below a
  CTE scan reaches per CTE row (item 7).

**Changes:**
1. **The refusal.** `validate_cte_execution_shapes` accepts an INNER
   INDEX_SCAN child below a CTE_SCAN root when every data node runs at
   least the A1 version (`getMinDbNodeVersion`, as
   `check_data_node_version` does).
   - Below that version, the refusal stays, with a message that names the
     version.
   - A LEFT index scan stays refused until A3.
   - The TABLE_SCAN arm is unreachable, because the planner never makes a
     TABLE_SCAN child. Keep it as a guard.
2. **The I.16b/c rewrite.** Its demoted root, now an INNER index scan,
   becomes legal. `m_partial_key_demoted_alias` and its message stay only
   for the cases still refused (a LEFT join, or below the version).
3. **`cross_table_bound_op`.** Today it requires a stored column on both
   sides ("Cross-table index bound setup requires stored-table columns").
   When one side is a CTE output, return "not a bound for this operation",
   so that the comparison stays a filter instead of throwing. A range bound
   from a CTE output is not part of A2.
4. **Root access.** `decide_root_access` falls back from a lookupCte root
   to a scanCte with a filter when the plan has a scan child. Keep that,
   and say it in a comment.
5. **Chaining for aggregation.** `chainWalk` already moves an INNER index
   scan below lookups under a CTE scan root. Update the comments that say a
   scan below a CTE scan is refused:
   - `build_cte_scopes` (the Phase 4 comment);
   - `chainForAggregation` and `isChainableCteLookup` in QueryPlanner.cpp.
6. **The I.16a message** (RonSQLPreparer.cpp around :1766 and :22338)
   advises: "place the multi-key CTE on the joined root and join the
   smaller table to it". With a non-unique join column below the version,
   that advice leads into the refusal. Advise grouping the CTE by the join
   columns.
7. **EXPLAIN** (optional). For the index scan below a CTE scan, print
   whether its bound gives one fragment per CTE row or all of them. There
   is no optimizer, so the developer should see p.

**MTR.**
- **Refusals that turn into results.** Record them in the ronsql and
  ronsql_jit result files:
  - `ronsql_cte_partial_key` Tests 11, 12 and 13;
  - the two `ronsql_parser_cte` refusals: the F18 demoted root, and a CTE
    root with an index-scan child.
- **Restore** the shape of `ronsql_minmax_string` Test 4 that motivated
  Phase N.1.
- **Add a dd include** for the ronsql_cte suites (5 topologies plus jit).
  - Cases:
    - a CTE root with an index-scan child in the main query, aggregating;
    - the same as a projection, with LIMIT and ORDER BY;
    - the same in a CTE body;
    - more than 4096 parent rows;
    - string, DECIMAL and date join keys;
    - NULL join keys;
    - a lookup below the scan child;
    - the G1 refusal of a scan beside the aggregation leaf.
  - Compute the expected rows from the data formulas.
- **Batch size.** Correct the comment of `batch_size_cte_scan_cases.inc`
  (lines 12-15) and restore the case it dropped.
- **Fuzzer.** In `tools/rondb-cli/internal/fsq/fuzz/envelope.go`, the
  `cte-partial-key` expectation changes from Reject to a compare for the
  INNER cases. Rerun the fuzzer at seed 2.

### A3. A LEFT index scan below a CTE scan

**Status:** written 2026-12-12; not yet built or tested.
- **No kernel change.** `validateAggregateFlags` already buffers the CTE
  scan's rows with match bits for an outer-joined scan leaf below it, and
  `handleAggLeafScanComplete` makes the NULL-extended rows when the leaf
  completes, which since A1 is once per CTE batch.  The block tests and
  MTR cases below check that.
- **RonSQL.** `check_cte_execution_shape` accepts every index scan below
  a CTE scan on 26.10.2 data nodes (INNER, LEFT, anti).
- **Tests.**
  - testCteNdbApiOuterJoin Tests 38 and 39 with LEFT shapes.
  - `ronsql_cte_dd_cte_scan_index` cx-13..17: LEFT directly below the
    CTE scan, in a body grouped by a CTE column, anti, a LEFT
    projection, and a LEFT index scan in the middle.
  - bs-24 and bs-25: a LEFT index scan below a 1500-group CTE scan, with
    and without a real-time break after every group.
- **Correction 2026-12-16: no statement makes the anti shape.**
  - `LEFT JOIN t ... WHERE t.col IS NULL` becomes an anti join only with
    a CTE on the right side (Phase K, `is_anti_join_promotable`). With a
    table on the right side RonSQL refuses it.
  - `NOT EXISTS` becomes an anti join only in a statement without WITH
    and joins (`exists_as_join`).
  - cx-15 assumed the first form. It never ran, because the test stopped
    at cx-13 until 08a30d38e0a. It now checks the refusal.
  - The docs say the same (rondb-docs df58daa).

**Kernel.**
- `validateAggregateFlags` already buffers the CTE scan's rows with match
  bits when it is an ancestor.
- With A1, the NULL-extended rows of the scan child for CTE rows it did not
  match are sent at the end of each batch (`handleAggAncestorComplete`).
- Check them against the quiescence sweep `handleAggCteScanBatchComplete`
  so that no NULL row goes out twice. This is the main risk.
- An anti-join (`LEFT JOIN ... WHERE x IS NULL`) follows the same path.

**RonSQL.** Lift the LEFT case in `validate_cte_execution_shapes`. The
match type, `attach_on_filters` and the F19 scan root need nothing new.
`ronsql_cte_partial_key` Test 5 stays refused: it is a LEFT partial-key
join to a CTE, which is the CTE-scan-below shape that is out of scope.

**Tests.**
- Block tests: LEFT and anti variants of the A1 tests.
- MTR: LEFT and anti cases in the A2 include, with NULL-extended rows in a
  projection and under COUNT(*) and SUM.

## B. Bugs and release risks

### B1. The rows of a join aggregation bypass DBTC while the API is not connected

**Status:** written 2026-12-12 (`Dblqh::joinAggResultRoute`, error
inserts 5169 and 5170, MTR `ronsql.ronsql_joinagg_route`); not yet built
or tested.

**Verified 2026-12-12.**
- DBTC sends `routeRef = reference()` in JOIN_AGG_SETUP_REQ
  (DbtcMain.cpp:33063). DblqhProxy stores it in `state->m_routeRef`
  (DblqhProxy.cpp:3011), and nothing reads it.
- Three places send the groups of a main aggregation straight to
  `state->m_resultRef`, without a route:
  - `sendEvictedAggGroup` (DblqhMain.cpp:17074);
  - the single-row result (:22053);
  - `continueJoinAggSend` (:22237).
- The CTE final read routes through DBTC when the API is not connected
  (around :23034-23053), and so does a table scan (`set_scan_api_route`,
  :5206).

**The failure.** A node restart opens the window: the node owns groups
after the copy phase, but API nodes connect to it only at the end of the
restart. Inferred from the code, not reproduced:
- the groups that hash to that node are lost;
- the API waits for the rows that the COMPLETE_CONF promised;
- it fails with 4008 only after 3 × 120 s with no TC_HBREP. Each TC_HBREP
  resets the wait (`ndb->m_start_time`, Ndbif.cpp:1455), so the wait may
  last longer.
- RonSQL answers 4008 with 503 and does not retry it.

Rolling restarts and upgrades hit this.

**Fix.**
- In the three send sites, pass `state->m_routeRef` to `sendTransIdAIRow`
  when `getNodeInfo(refToNode(state->m_resultRef)).m_connected` is false.
- An aggregate's rows have no KEYINFO20 to pair with, so a decision per
  row is enough. Deciding per send batch, like `set_scan_api_route`, is
  also fine.
- `sendTransIdAIRow` already handles a route for short and fragmented
  rows.
- **Ordering, to verify.** The COMPLETE_CONF goes to the COMPLETE_REQ's
  sender. If that is the DBTC instance of `routeRef`, rows routed through
  it reach it before the CONF on the same JBB path from the same thread.
  Check that the sender and `routeRef` are the same block instance.

**Test.**
- Add a new DBLQH error insert (a free number from `ERROR_codes.txt`) that
  makes the three sites take the route as if the API were not connected.
- Use it in a block test or an MTR case with the expected rows:
  - a single-row aggregate;
  - a multi-group aggregate of several send batches;
  - an aggregate with eviction (insert 5126, maxGroups = 3).

  The rows must match.
- Also cover the CTE routed path with the same insert.

### B2. Statement deadline, cancellation, client disconnect, the 60 s idle close

**Status:** B2.1 written 2026-12-12, not yet built or tested.
- **NDB API.** `Ndb::setStatementLimits(deadlineMs, cancel)`,
  `clearStatementLimits()`, `getStatementLimits()`. The deadline is on
  the clock of `NdbTick_CurrentMillisecond()` (the public headers do not
  use `NDB_TICKS`); 0 means none.
- **The waits.** `NdbImpl::wait_scan_limited()` (trp_client.cpp) is used by
  `NdbQueryImpl::awaitMoreResults`, `NdbScanOperation::nextResultNdbRecord`
  and `NdbIndexScanOperation::ordered_send_scan_wait_for_all`. Without
  limits it is the old `wait_scan`. With limits it waits in slices on a
  clock of its own and sets `m_start_time` to the slice's start, so a
  changed `m_start_time` after a slice is a TC_HBREP in it: the "3 x
  timeout without a TC_HBREP" rule holds across the slices, and a TC_HBREP
  no longer stretches a slice past the deadline.
- **Errors** 4043 "Statement deadline expired" and 4044 "Statement
  cancelled", class AE (permanent). They are handled as 4008: the scan
  stays open at the kernel, `execCLOSE_SCAN_REP(error, true)` for
  NdbScanOperation, `setWaitFailed(error, true)` for NdbQuery, and
  `closeTcCursor`'s `timeoutCase` covers them (force release).
- **Error insert 5171** (DBLQH) holds the main merge, one round every
  100 ms, with the COMPLETE heartbeat.
- **Tests.** testJoinAggNdbApi Tests 29-32 (`--only`, debug), MTR
  `ndb_push_agg.testJoinAggNdbApiStatementLimits` with the leak DUMPs:
  4043 at 2.0-2.5 s, 4044 at 1.0-1.3 s, TC_HBREP (8317) keeps a limited
  wait going past 3 x 2 s, and without TC_HBREP a limited wait still
  fails with 4008 at 6-7 s.

B2.1 committed 2026-12-14 (`15554c1988f`). B2.2 written 2026-12-14, not
yet built or tested.
- **Params.** `RonSQLExecParams` has `deadline_ms`, `timeout_ms` and
  `cancel`. The deadline is a `Uint64` on the clock of
  `NdbTick_CurrentMillisecond()`, the NDB API's, not `NDB_TICKS` as
  designed below. `execute_subqueries` copies all three.
- **Guard.** `RonSQLStatementLimitsScope` (RonSQLPreparer.cpp) installs
  them on the Ndb object for `execute()` and puts back what was there. A
  statement without limits leaves the Ndb object alone.
- **Checks.** `ronsql_check_statement_limits()` (RonSQLCommon.hpp) runs:
  - at the end of the constructor;
  - at the start of `execute()`;
  - before each subquery;
  - every 1024 rows in the three drain loops (single-table pass-through,
    the join drain, `execute_passthrough_drain`).

  A set cancel flag wins over the deadline.
- **Verdict.** `ndb_error_verdict` and `throw_classified_ndb_error` map
  4043 to TIMEOUT and 4044 to CANCELLED, before the retryable test. The
  message names the limit ("The statement exceeded its timeout of N
  ms.").
- **Classes.** TIMEOUT ("timeout") and CANCELLED ("cancelled"), only ever
  given explicitly. The HTTP mapping moved here from B2.4, because
  `ronsql_http_code_for` must handle every class:
  - TIMEOUT is `GATEWAY_TIMEOUT` (504), which ronsql_ctrl.cpp allows;
  - CANCELLED is `CLIENT_CLOSED_REQUEST` (499), never sent, so the ctrl
    still answers it with 500 until B2.5/B2.6 send nothing.
- **ronsql_op.**
  - Each attempt starts with the check.
  - A temporary error is answered at once as a TIMEOUT or CANCELLED error,
    with its own code, in three cases:
    - it arrived past the deadline (the last attempt too, ahead of the 503
      for exhausted retries);
    - its retry's sleep, with ndb_retry_sleep's jitter, would end past the
      deadline;
    - the statement was cancelled.

    The query-memory budget (B3) is checked first.
  - The permanent-error response is one helper,
    `ronsql_op_permanent_error`.
- **Tests.**
  - ErrorClassUnitTest: class names, verdicts for 4043/4044 (after output
    and tagged too), messages, and when a limit has passed.
  - ronsql_http_code_test: 504 and 499.
  - No caller sets a limit before B2.3 (ronsql_cli) and B2.4 (RDRS), so
    the end-to-end tests come with them.

B2.2 committed 2026-12-14 (`c595d5492fc`). B2.3 written 2026-12-14, not
yet built or tested.
- **`--timeout-ms N`** (0, the default, means none).
  - The deadline counts from when the connection to the cluster is ready,
    so it bounds the statement and its retries, not the connect.
  - It needs `--connect-string`; a value that is not a decimal number up
    to 2^32 - 1 is a command-line error (exit 1).
- **SIGINT.** Once connected, a handler sets the cancel flag
  (`RonSQLExecParams::cancel`). While ronsql_cli connects, a SIGINT still
  ends it at once. `SA_RESETHAND` makes a second SIGINT end it at once
  too, while the close of a cancelled statement still waits (until K2 for
  the main merge).
- **Exit code 4** for TIMEOUT and CANCELLED.
- **Retries.** The retry loop answers a temporary error with exit 4 in the
  cases ronsql_op answers it with 504. Each attempt starts with the check.
- **Help.** The help text documents the option, SIGINT and the exit codes.
- **Test.** MTR `ronsql.ronsql_cli_timeout` (debug, error insert 5171):
  - ct-1: `--timeout-ms 1000` gives exit 4 and NDB error 4043;
  - ct-2: SIGINT gives exit 4 and 4044. It is sent once a DBTC scan
    record has been in use for 5 polls, so it reaches the wait, not the
    connect;
  - ct-3/ct-4: the result with `--timeout-ms 60000` and `0`;
  - ct-5/ct-6: the command-line errors;
  - then the leak checks.

  ronsql_cli runs in the background (`include/ronsql_cli_held_merge.inc`),
  and the insert is cleared once its wait has ended, so that its close
  can end.

B2.3 committed 2026-12-14 (`384fe6d57f5`). B2.4 written 2026-12-14, not
yet built or tested.
- **Configuration.** `RonSQL.DefaultStatementTimeoutMs` and
  `RonSQL.MaxStatementTimeoutMs` (Uint32, both 600 000).
  - PROBLEM if either is 0, or Default is above Max.
  - The description of Default names the idle close
    (`REST.IdleConnectionTimeoutS`, 60 s when 0).
- **The header.** `ronsql_request_timeout_ms` (ronsql_ctrl.cpp) reads
  `x-ronsql-timeout-ms`:
  - absent, empty or 0 means the default;
  - digits only;
  - above Max gives 400 "limit", not clamped;
  - not a number gives 400 "semantic".

  `RonSQLRequest::reply_permanent` answers such an error. The
  authorization's parse-time rejection now uses it too.
- **The clock.** `RonSQLCtrl::ronsql` reads `NdbTick_CurrentMillisecond()`
  first thing, so the queue and the parse count:
  `deadline_ms = accepted + timeout_ms`. A request whose deadline passed
  in the queue is answered 504 by the first attempt's check (B2.2); B2.5
  adds the timer and the message.
- **504.** In B2.2 already.
- **The router path.** `mysql_router_ronsql_handler` (main.cc) gets the
  default timeout from when it is called.
  - Its RonSQL errors fall back to mysqld (`MysqlConn::GetRequest`), a
    timeout too, so a statement past its deadline then runs again on
    mysqld without one.
  - Unchanged here; a decision for later.
- **Test.** MTR `ronsql.ronsql_statement_timeout` (debug, error insert
  5171, its own `.cnf` and `rdrs_config_template_timeout.json`: Default
  3000, Max 10000, NumThreads 1, MaxQueuedRequests 4):
  - st-1: header 1000 gives 504, timeout, 4043;
  - st-2: no header gives 504 at the default 3000;
  - st-3: 20000 gives 400 limit;
  - st-4: `1s` gives 400 semantic;
  - st-5/st-6: 0 and 10000 give the result;
  - then the leak checks.

  Until B2.5, RDRS answers only after the close, which waits for the held
  merge, so `include/ronsql_rdrs_timeout.inc` sends the request in the
  background and clears the insert 2 s after the deadline. B2.5 adds the
  times, the queue cases (d), (e) and the idle close (g).

B2.4 committed 2026-12-14 (`71b14c8824c`), after two fixes found by the
B2.3 test:
- `905d9ee6742`: `closeTcCursor` logs "closed scan after timeout" only
  after a real 4008.
- `84ad9b2317b`: the slices of `wait_scan_limited` wait quietly; a
  VM_TRACE build printed two lines on stdout per slice.

B2.5 written 2026-12-14, not yet built or tested.
- **The answer** (`RonSQLAnswer`, ronsql_ctrl.cpp). It holds:
  - the drogon callback;
  - an atomic answered flag, exchanged by `send()`;
  - the statement's cancel flag, which is now `RonSQLExecParams::cancel`
    of every /ronsql statement;
  - `started`;
  - the metrics.

  The request holds it through `ResponseCallback`, and the watcher holds a
  weak reference. Whoever sends first is heard.
- **The timer: a deadline watcher thread instead of a trantor timer per
  request.**
  - An invalidated trantor timer stays in its queue until it expires,
    which is 600 s by default.
  - `RonSQLWorkerPool::add_deadline` / `remove_deadline` keep a map by
    (deadline, sequence) of weak references.
  - Thread `RonSQLDeadlines` sleeps until the earliest deadline, then calls
    `deadline_passed()` outside its lock. That sets `cancel` and, if
    nothing answered yet, sends 504 "timeout":
    - "It is cancelled, and stops at its next wait for the data nodes" if
      it started;
    - "while it waited for one of the RonSQL.NumThreads = N RonSQL
      workers, so it did not run" if it had not.
  - The request registers before the submit and removes its deadline
    when it is destroyed.
  - With NumThreads = 0 there is no watcher: the IO loop runs the
    statement, and only the NDB deadline applies.
- **The queue drop.** `worker_loop` drops a job whose `dropped()` is true
  (cancel set) without running it.
- **Metrics.** `RonSQLEndPointMetricsUpdater` records the response the
  client got and when (`responded()`), so a 504 from the watcher counts as
  5xx with its own latency. A request never answered counts as 4xx (499).
- **Test.** `ronsql.ronsql_statement_timeout`:
  - st-1/st-2 are now answered by the watcher within 2 s and 4 s, with the
    merge held, and without the NDB error header;
  - st-7: a statement in the queue behind one held statement (header 500)
    gets 504 "so it did not run" within 1.5 s, and the held one then
    answers with its result;
  - st-8: the next statement runs; the queued one was dropped.
  - (e) and (g), the disconnect, come with B2.6. (f), a 1218 retry with
    insert 5155, is left out: 5155 fails the next key read on the node,
    from any client.

B2.5 committed 2026-12-14 (`6ebf21d79b9`). B2.6 written 2026-12-14, not
yet built or tested.
- **The registry.** `RonSQLConnectionRegistry` (ronsql_ctrl.cpp) is a
  multimap, since pipelined requests share a connection:
  - key: the `trantor::TcpConnection*`;
  - value: a weak reference to the request's `RonSQLAnswer`;
  - guarded by a mutex, with an entry count so that a close with no entry
    takes no lock.

  A request adds its entry just before the submit, on the connection's IO
  loop. A connection already closed there cancels the statement at once.
  The request removes its entry in its destructor; only the request ever
  removes it. Its callback keeps the connection alive until then, so the
  address is not reused while the entry exists.
- **The event.** `ronsql_connection_event` is drogon's connection callback
  (`app().setConnectionCallback` in main.cc; the main port did not use
  one). On a close it calls `connection_lost()` on each entry of the
  connection, which sets `cancel` and `m_client_gone`:
  - a queued statement is dropped (B2.5);
  - a running one stops at its next wait (4044);
  - its answer is dropped, and the metrics count it as 4xx (499): `send()`
    records no response for a client that is gone.

  The idle close (`REST.IdleConnectionTimeoutS`) is such a close too.
- **Not covered.**
  - With NumThreads = 0 nothing registers: the statement runs on the IO
    loop that would see the close.
  - The MySQL protocol endpoint has no disconnect cancel.
- **Test.** `ronsql.ronsql_statement_timeout`, via
  `include/ronsql_rdrs_disconnect.inc`. Each case reads the /ronsql
  counters of `/metrics` before and after:
  - st-9: `curl --max-time 1` on a held statement;
  - st-10: the same while it waits in the queue behind a held one;
  - st-11: the idle close; the test template now sets
    `IdleConnectionTimeoutS` 6.

  Each shows one 4xx and no 5xx, nothing answered, and the next statement
  runs. Without the cancel the statement would end with a 2xx once the
  merge is released.

B2.6 committed 2026-12-14 (`29720fcb5af`). B2.7 written 2026-12-14, not
yet built or tested.
- **K1.** `close_scan_req` (DbtcMain.cpp), in the CTE stage, used to
  record a close and return while a CTE scan, a redistribution or a worker
  was still running. The close then took effect only when that ended. Now
  the close takes the `abortCteQuery` path, as a failed CTE completion
  does: the completions still running are cancelled, the workers are
  closed, and the close is confirmed once both have drained. This covers
  the API's SCAN_NEXTREQ(close), TCRELEASEREQ, API failure and a failed
  worker.
  - Only once every SETUP and RELEASE reply is in: the abort needs the
    state keys. A SETUP reply comes back soon, and its failure handling
    (`joinAggSetupRoundDone`) closes again.
- **The close check of K3.**
  - **DBTC.** `closeReadyCteStates`, once per scan, from `close_scan_req`
    as it closes the workers (any close of a query with CTEs, in the CTE
    stage or the main query), sends JOIN_AGG_CANCEL_REQ to every node's
    state of each ready CTE. Ready means its completion record is
    REC_COMPLETE: the CONF comes after CTE_READY.
  - **DBLQH.** `execJOIN_AGG_CANCEL_REQ` takes a CTE_READY state to ERROR
    without a reply; its completion was answered when it became ready. The
    state is released as before.
  - **The loops.** Each slice checks that its CTE is still CTE_READY.
    `continueCteScanEmit` and `cteLookupBatchExec` already did; the
    aggregation feed (`cteScanAggFeed`) now does too, on each round,
    before the 5144 hold. A slice that finds its CTE out of CTE_READY
    answers with a REF (1264), its consumer closes, and DBSPJ's abort,
    already running for the close, ignores the error.
  - So a CTE scan whose filter keeps no group, which walks the whole CTE
    in one batch, stops at its next slice, as do a feed and a batch of
    lookups.
  - The heartbeat of K3 (count the groups walked, not the rows sent)
    comes later.
- **Error insert 5172** (DBLQH): a CTE scan that sends rows breaks after
  every group, as 5165, and each next slice comes 100 ms later, so a walk
  of N groups takes N x 100 ms.
- **Test.** MTR `ronsql.ronsql_cte_close` (debug, include
  `ronsql_cli_held_close.inc`): ronsql_cli `--timeout-ms 1000`, and
  ronsql_cli must end within 10 s while the insert is still set.
  - cc-1: CTE b aggregates a scan of CTE a, and 5144 holds that feed.
    K1 and the feed check.
  - cc-2: the main query scans CTE a (600 groups) with a filter that
    keeps none, and 5172 makes the walk take 30 s on each node. The walk
    check.
  - cc-3: the same statements without an insert give their results.
  - Then the leak DUMPs.

  Without B2.7 each case ends only when the insert is cleared. This
  replaces the two block tests planned for B2.7. Insert 5147 holds a
  CTE_SCAN_CONF already built, and no close check can stop that hold:
  DBSPJ waits for the held reply in any case (testCteDbtc SM-3).

**Verified 2026-12-12.**
- **No deadline.**
  - `RonSQLParams` (ronsql_data_structs.hpp) and `RonSQLExecParams`
    (RonSQLCommon.hpp) have no timeout or cancel field, and RonSQLPreparer
    has no timeout or cancel logic.
  - An unknown JSON key in a /ronsql body is answered with 400
    (json_parser.cpp:132-138), so an older RDRS would reject a new body
    field. The timeout therefore comes in a request header (decision 8),
    as `x-ronsql-phases` does.
- **The queue.** `worker_loop` (ronsql_worker_pool.cpp:111-127) runs a job
  however long it waited and whether or not its client is still there.
  `Job::cancel()` is used only at shutdown.
- **No kill.** /ronsql has POST routes only.
- **The 60 s idle close.**
  - `IdleConnectionTimeoutS = 0` keeps drogon's built-in 60 s (main.cc:923).
  - Trantor extends a connection's life only on a read or a write, and its
    kickoff entry force-closes the connection when it expires, even while a
    request is being processed. Drogon pauses the kickoff only for
    `sendAsyncStream`.
  - The response to the dead connection is dropped, and the worker runs
    the statement to its end.
- **The NDB API has no statement limit.**
  - `NdbQuery::nextResult` and `NdbScanOperation::nextResult` take no
    timeout. No public call wakes a waiting thread.
  - The 3 × `get_waitfor_timeout()` wait (NdbQueryOperation.cpp:3498) is
    measured from `ndb->m_start_time`, which every TC_HBREP resets
    (Ndbif.cpp:1455). DBTC sends TC_HBREP while the data nodes report
    progress.
  - So a long join-aggregation or CTE phase never times out in the API,
    and the close waits in `closeTcCursor` are unbounded in the same way.
- **Retries.** `ronsql_op` makes up to 10 attempts, with sleeps starting at
  10 ms and doubling up to 1 s. ronsql_cli makes 3 attempts, 50 ms apart.
  The MySQL-router path also goes through `ronsql_op`.

**Design.**
1. **The deadline.**
   - **Configuration.**
     - RDRS gets two settings: `RonSQL.DefaultStatementTimeoutMs` and
       `RonSQL.MaxStatementTimeoutMs`. REST always has a finite limit: it
       is a PROBLEM if Max is 0 or Default is above Max.
     - A /ronsql request may carry the header `X-RonSQL-Timeout-Ms`.
       Drogon gives header names in lower case, as
       `x-ronsql-timeout-ms`.
       - Absent or 0 means the default.
       - A value that is not a decimal number is answered with 400.
       - A value above Max is answered with 400, class "limit".
       - An RDRS without this change ignores the header, and D says so.
     - ronsql_cli gets `--timeout-ms=N`, where 0 means none.
     - The router path uses the default.
     - The clock starts when `RonSQLCtrl::ronsql` accepts the request, so
       time in the queue counts.
   - **Carrying it.** `RonSQLExecParams` gets:
     - `NDB_TICKS deadline` (invalid means none);
     - `Uint32 timeout_ms`, for messages;
     - `const std::atomic<bool>* cancel`.

     `execute_subqueries` copies the params one field at a time, so it
     must copy these too.
2. **NDB API limits.**
   - **The call.** Add `Ndb::setStatementLimits(deadline, cancel)` and its
     clear, kept in NdbImpl. `RonSQLPreparer::execute()` installs them
     with a scoped guard that saves and restores the previous limits, so
     nested subqueries are safe.
   - **The waits that observe them:**
     - `NdbQueryImpl::awaitMoreResults`;
     - `NdbScanOperation::nextResultNdbRecord`;
     - `ordered_send_scan_wait_for_all`.

     Each wait polls in slices of at most the time left (200 ms when a
     cancel flag is set) and keeps the old "3 × timeout without TC_HBREP"
     rule across the slices. `wait_scan` resets its start time on every
     call, so the "quiet since" time must be kept outside it.
   - **When a limit passes,** the wait fails with new error 4043
     "Statement deadline expired" or 4044 "Statement cancelled". Confirm
     that the numbers are free with `git grep -w`.
   - **Close waits are not limited**: `closeTcCursor`, `close_impl`,
     `parked_close_done` and `releaseConnectToNdb`. They release kernel
     state. The `timeoutCase` of `closeTcCursor` covers 4043 and 4044, so
     the scan transaction is force-released.
   - **Lookups are left alone** (`executeNoBlobs`). The kernel's deadlock
     timer bounds them.
3. **RonSQL checks.**
   - `check_deadline()` throws `RonSQLPermanentError(TIMEOUT)`. It is
     called:
     - after the constructor phases;
     - at the start of `execute()`;
     - before each subquery;
     - every 1024 rows in the drain loops.
   - `ndb_error_verdict` maps 4043 to TIMEOUT and 4044 to CANCELLED, ahead
     of the retryable test.
   - `ronsql_op` checks the deadline before each attempt, sleeps at most
     the time left, and turns a retryable error that arrives after the
     deadline into a timeout.
4. **Error classes.**
   - **TIMEOUT** ("timeout") maps to HTTP 504.
     - Add `GATEWAY_TIMEOUT = 504` to rdrs_dal.h, `ronsql_http_code_for`
       and the codes ronsql_ctrl.cpp allows.
     - The headers are `X-RonSQL-Error-Class: timeout`, plus
       `X-RonSQL-NDB-Error: 4043` when an NDB wait expired.
   - **CANCELLED** ("cancelled") sends no response, since the client is
     gone. The metrics count it as 499.
   - **Never retried.** Both are permanent errors.
   - **ronsql_cli** exits with 4.
5. **Answering at the deadline from the IO loop.**
   - A `shared_ptr<RonSQLAnswer>` holds the drogon callback,
     `std::atomic<bool> answered`, `std::atomic<bool> cancel` and a timer
     id. `ResponseCallback`'s called-flag becomes an atomic exchange.
   - At submit, the IO loop arms `runAfter(time left)` (trantor). When it
     fires, it sets `cancel` and, if nothing has answered yet, sends 504.
     The client then gets its answer on time even while the worker waits
     in a close. The worker finishes the cleanup, so the pool stays the
     admission limit.
   - `worker_loop` drops a job whose `cancel` is set. It answers 504
     ("waited N ms in the queue") only if the timer has not answered.
   - With `RonSQL.NumThreads = 0` the IO loop runs the statement, so only
     the NDB deadline applies.
6. **Client disconnect.**
   - Why not ask the connection: drogon's response callback holds a
     strong `TcpConnectionPtr`, so a `weak_ptr` never expires while the
     request is pending, and the connection status is written by the IO
     loop without synchronisation.
   - Instead, register `app().setConnectionCallback` (the main port does
     not use it today). On `disconnected()`, look the connection up in a
     registry guarded by a mutex (`TcpConnection*` → `weak_ptr<RonSQLAnswer>`)
     and set `cancel`.
   - Register in `RonSQLCtrl::ronsql` and unregister in the request's
     destructor. Reuse of the pointer is safe, because the callback keeps
     the connection alive until then.
7. **The idle close. No change (decision 5).** Drogon's idle close stays
   as it is: `IdleConnectionTimeoutS`, 60 s by default.
   - A statement that runs longer loses its connection.
   - With step 6, that disconnect cancels the statement. So over REST the
     effective limit is the lower of the statement timeout and
     `IdleConnectionTimeoutS`.
   - D documents this: for long statements, set `IdleConnectionTimeoutS`
     at or above the statement timeout.
8. **Cancelling the kernel work.**
   - **What already works.** A join-aggregation scan that is RUNNING
     closes promptly: DBTC's `close_scan_req` forwards
     SCAN_NEXTREQ(close) to the DBSPJ fragments, DBSPJ aborts, and
     RELEASE frees the states.
   - **What does not**, so a worker can wait in `closeTcCursor` until the
     phase ends:
     - In the CTE stage DBTC records an API close and returns. The close
       takes effect only when the current CTE scan or redistribution
       ends. `TCRELEASEREQ` and API failure take the same deferred path,
       so a killed ronsql_cli holds its API node id until then.
     - The main COMPLETE (merge and send) cannot be cancelled:
       `execJOIN_AGG_CANCEL_REQ` accepts CTE states only.
     - The CTE emit, feed and lookup-batch loops (`cteScanEmitResults`,
       `cteScanAggFeed`, `continueCteScanEmit`,
       `continueCteLookupBatch`) have no close check and no heartbeat.
   - **The fixes:**
     - **K1.** An API close, TCRELEASEREQ or API failure during the CTE
       stage takes the `abortCteQuery` path, as internal errors already
       do.
     - **K2.** DBTC sends JOIN_AGG_CANCEL_REQ in WAIT_JOIN_AGG_COMPLETE,
       and DBLQH accepts main merge and send states. Those already check
       `isAborting()` in each slice.
     - **K3.** A per-slice close check in the CTE loops, so that K1 can
       stop a long CTE walk. Its second half, a heartbeat that counts the
       groups walked rather than the rows sent, comes later.
   - **In this release:** K1 and the close check of K3 (decision 6).
   - **Later:** K2 and the heartbeat of K3. Measure first how long the
     main merge and send take with many groups, with `ronsql_large` Q6
     (100k groups).

**Steps.** S is under 50 lines, M is 50-200, L is over 200.

| Step | What | Size |
|---|---|---|
| B2.1 | NDB API limits, 4043/4044, `closeTcCursor` `timeoutCase`, a DBLQH error insert that holds the main merge 100 ms per CONTINUEB round with heartbeats on (next free number) | M |
| B2.2 | RonSQL params, guard, checks, subquery copy, verdict and classes, the `ronsql_op` deadline, ErrorClassUnitTest | M |
| B2.3 | `ronsql_cli --timeout-ms`, SIGINT sets `cancel`, exit 4 | S |
| B2.4 | RDRS config, the `X-RonSQL-Timeout-Ms` header, 504, the clock at acceptance, the router path | S/M |
| B2.5 | The answer object, the IO-loop timer, the queue drop | M |
| B2.6 | The disconnect registry | M |
| B2.7 | K1 (M) and the close check of K3 (M) | M/L |

B2.1 to B2.6 answer the client on time and stop the statement at its next
wait. B2.7 frees the worker and the kernel state of a statement in the CTE
stage promptly instead of at the end of the phase. A statement in the main
merge and send still holds its worker until that ends, until K2.

**Tests.** None exist yet. The leak checks are those of
`suite/ronsql_large/include/mem_leak_dumps.inc`.
- **Block tests** (testJoinAggNdbApi, with MTR wrappers in ndb_push_agg):
  - A 2 s deadline with the merge-holding insert: `nextResult` fails with
    4043 within 2.0-2.5 s, `close()` returns once the insert is cleared
    (after K2, later, without clearing it), and the leak DUMPs are clean.
  - A cancel set by another thread at 1 s: 4044 within 1.3 s.
  - Insert 8317 (TC_HBREP every second) with the merge-holding insert and
    no limits: no 4008 after 10 s. This pins the heartbeat behaviour.
  - Insert 5147 (a CTE scan reply held) with a raised deadlock-detection
    timeout: the deadline closes the query and the leak DUMPs are clean.
    With K1, `close()` returns without waiting for the held reply.
  - A CTE of many groups, walked by a CTE scan with a filter that keeps
    none, and a deadline: with the close check of K3, the walk stops
    within a slice of the close.
- **MTR `ronsql.ronsql_statement_timeout`.** Its own .cnf and RDRS
  template: Default 3000, Max 10000, NumThreads 1, MaxQueuedRequests 4.
  Requests go through curl with `-D` and `-w '%{http_code} %{time_total}'`.
  - (a) Header 1000 with the insert: 504, class timeout, NDB error 4043,
    under 2 s.
  - (b) No header: 504 at about 3 s.
  - (c) Header 20000: 400, class limit. Header `abc`: 400.
  - (d) One statement held in the background, then a second with header
    500: 504 "in the queue".
  - (e) `curl --max-time 1` on a held statement, then clear the insert:
    the next statement answers 200 within 3 s (the worker was freed), and
    the leak DUMPs are clean.
  - (f) Insert 5155 (one 1218): 200 with `attempts=2`, so retries still
    work.
  - `ronsql_cli --timeout-ms=1000` with the insert: exit 4 and `[timeout]`
    on stderr.
  - (g) With `IdleConnectionTimeoutS` set to 5 in the template, a
    statement held for 8 s loses its connection at about 5 s. The
    disconnect cancels it: the worker is free for the next statement, and
    the leak DUMPs are clean.

**Decisions**, all taken 2026-12-12.
1. **Defaults. Decided 2026-12-12.**
   - The statement timeout is 600 s by default: both
     `RonSQL.DefaultStatementTimeoutMs` and `RonSQL.MaxStatementTimeoutMs`
     default to 600 000.
   - Both can be configured higher. A request's header may ask for up to
     Max.
2. **Names. Decided 2026-12-12:**
   - `RonSQL.DefaultStatementTimeoutMs` and `RonSQL.MaxStatementTimeoutMs`;
   - the request header `X-RonSQL-Timeout-Ms` (decision 8);
   - `--timeout-ms`;
   - NDB errors 4043 and 4044, if `git grep -w` shows them free.
3. **A value above Max. Decided 2026-12-12:** answered with 400, class
   "limit", not clamped.
4. **A deadline that passed in the queue. Decided 2026-12-12:** answered
   with 504.
5. **The idle close. Decided 2026-12-12:** no change. Drogon's idle close
   stays as it is (step 7); there is no trantor patch, and the idle
   timeout is not tied to Max.
6. **K1-K3. Decided 2026-12-12:** K1 and the close check of K3 are in
   this release. K2 and the heartbeat of K3 come later.
7. **A kill endpoint. Decided 2026-12-12:** deferred. The registry of
   step 6 could later be keyed by `operationId`.
8. **How a request asks for a timeout. Decided 2026-12-12:** a request
   header, `X-RonSQL-Timeout-Ms`, not a JSON body field.
   - An older RDRS would answer 400 to an unknown body field and fail the
     whole request. It ignores an unknown header and runs the statement
     without the timeout.
   - D must say this, so that a client that depends on a short timeout
     checks the RDRS version.

### B3. An out-of-memory error is retried ten times

**Status:** written 2026-12-12 (`ronsql_is_query_memory_error`,
`RONSQL_QUERY_MEMORY_ATTEMPTS` in RonSQLCommon.hpp, the RDRS and
ronsql_cli retry loops, ErrorClassUnitTest, MTR
`ronsql.ronsql_query_memory_retry`); not yet built or tested.

**Verified.**
- The RDRS loop retries every `RonSQLRetryableError` up to
  `max_attempts = 10` times, with backoff up to 1 s
  (ronsql_operation.cpp:84-201).
- `is_retryable_ndb_error` retries any TemporaryError
  (RonSQLPreparer.cpp:22513). That includes 20008 "Query aborted due to
  out of query memory" and 1870 "Failed to allocate memory", which a CTE
  materialisation that does not fit gives (it never evicts).
- `ronsql_large_mem_leak_errors` records the outcome: e5149a and e5126c,
  "10 attempts fail (HTTP 503)".

So a statement that needs more memory than the cluster has fills
QueryMemory ten times. Each time, other RonSQL queries and mysqld pushed
joins get 20008. Then the statement ends with "try again later".

**Fix.**
- Give 20008 and 1870 their own small retry budget: one retry after the
  backoff, because a concurrent query may have held the memory. After that,
  fail with RESOURCE (503) and a message that says the statement needs more
  query memory than the data nodes have free, and what reduces it: fewer
  groups, a smaller CTE, filtering inside the CTE body.
- 1250 (out of join aggregation state records) is pool exhaustion by
  concurrent queries. It keeps the normal retries.
- ronsql_cli uses the same verdict.

**Where.**
- `ndb_error_verdict` and `is_retryable_ndb_error` in RonSQLPreparer.cpp,
  with a new "memory" verdict, or a retry count carried by
  `RonSQLRetryableError`.
- The retry loop in ronsql_operation.cpp.
- `ErrorClassUnitTest`.

**Tests.**
- `ErrorClassUnitTest` cases for 20008, 1870 and 1250.
- `ronsql_large_mem_leak_errors` e5149a, e5149b and e5126c re-recorded
  with the new attempt count.

**Decision. Decided 2026-12-12:** one retry for 20008 and 1870, then
RESOURCE (503).

### B4. `MaxRespSize` does not stop the statement

**Status:** written 2026-12-12 (`ronsql_check_output` in
RonSQLCommon.hpp, called by the three row printers; the 413 of a
stopped statement in ronsql_ctrl.cpp and the MySQL-router handler;
MTR `ronsql_size_limits` rl-3 and rl-5..7); not yet built or
tested.

**Verified.**
- `CappedOStream` refuses writes past the cap and sets badbit. Every later
  write is a no-op, by design (capped_ostream.hpp).
- RDRS turns the cap into 413 only after `ronsql_op` returns
  (ronsql_ctrl.cpp:488-505).
- RonSQL's printers check no stream state, so the statement scans and
  formats its whole result into a stream that keeps nothing. A large
  projection holds a worker for its whole run and then answers 413.

**Fix.**
- In the drain and print loops of RonSQL, check `out_stream->bad()` at row
  boundaries:
  - the projection drain;
  - the passthrough drain;
  - the result printer's row loop;
  - the ORDER BY/LIMIT drain.
- Once it is bad, close the query the way the LIMIT path does
  (RonSQLPreparer.cpp around :16282-16329, and the I.14 early close around
  :17615), and throw `RonSQLPermanentError(LIMIT, ...)`.
- RDRS already maps that to 413 with its MaxRespSize message.
- The error is not retried. ronsql_cli writes to stdout with no cap and is
  unaffected.

**Test.** An RDRS case with a small `MaxRespSize` and a large projection
must answer 413. The `x-ronsql-phases` header shows that far fewer rows
were fetched than the table holds. Extend the existing MaxRespSize test
(see `rdrs_size_limits.md`).

## D. User documentation (rondb-docs), when everything else is done

rondb-docs was last updated for RonSQL on 2026-09-04. Edit the LaTeX
source and regenerate the Markdown with `./update-md`.

**Done 2026-12-15:** rondb-docs commit `124a65f` on branch
`ronsql-26.10.2`, from rondb-docs `origin/master` (whose RonSQL
chapters were last updated 2026-10-21, not 2026-09-04). The version is
26.10.2, because 26.10.1 was released long ago. The new gates and the
docs say 26.10.2; a rolling upgrade from 26.10.0 or 26.10.1 lacks them.
- It covers the list below, and the SQL that RonSQL accepts since
  2026-10-21 (RONDB-1167 and RONDB-1124).
- myrouter still routes a statement to mysqld after TIMEOUT or
  CANCELLED. The docs say nothing about this. myrouter is a testing tool,
  and that change waits for a later version (decided 2026-12-15).
- Found while writing it: an exhausted `JoinAggStatePoolSize` refused
  JOIN_AGG_SETUP with 20008. That error got B3's single retry and its
  "needs more query memory" message. It is 1250 now (`6cf8afc2ef6`).

**What to cover:**
- **Errors and retries:**
  - the error classes and their HTTP status codes (400, 413, 429, 503,
    500);
  - the `X-RonSQL-Error-Class` and `X-RonSQL-NDB-Error` headers;
  - which errors are retried and how often (B3).
- **Configuration:** `RonSQL.NumThreads`, `MaxQueuedRequests`,
  `MaxRespSize` (B4), the statement deadline (B2), and
  `JoinAggStatePoolSize`. Also `IdleConnectionTimeoutS`, which must be at
  least the statement timeout for long statements over REST (B2 step 7).
- **The `X-RonSQL-Timeout-Ms` request header** (B2): its range, the 504
  and its headers. An RDRS older than 26.10.2 ignores the header.
- **The upgrade order.**
  - RonSQL refuses every statement (503) until all data nodes run 26.10.0
    or later. So upgrade the data nodes before RDRS, or plan for RonSQL to
    be unavailable during the upgrade.
  - The A2 shapes need 26.10.2 on every data node.
- **The SQL accepted since September,** including the index scan below a
  CTE scan (A2/A3) and its cost (p, the fragments per CTE row).
- **The refused partial-key joins,** with the rewrites that work:
  - group the CTE by the join columns only;
  - make the table the root and look the CTE up on its full key.
- **Known limits:**
  - SUM and AVG over a DECIMAL with a scale are computed as a double;
  - the 1000-value cap of IN subqueries;
  - CTE bodies and subqueries each read the data at their own moment,
    read committed.

## Appendix: gaps found on 2026-12-12 and not planned

These are recorded so they are not found again. None is in this release
unless the maintainer adds it.

**Operations:**
- **SUM and AVG over a DECIMAL with a scale are computed as a double**
  (DbtupJitGlue.cpp:828; `ronsql_decimal_round_half_up.test`; CTE_TODO
  "Full DECIMAL precision"). A total of about 15 significant digits or
  more loses its lowest digits. This goes in D.
- **The MySQL-router RonSQL path** (`MySQLRouter.Enable`, off by default):
  - the database it records for `USE` is switched before the server has
    accepted it;
  - it does no MySQL privilege check;
  - every column is typed VAR_STRING;
  - a string 'NULL' becomes NULL;
  - an empty result is sent as an OK packet.
- **Observability:**
  - RDRS logs no RonSQL error, not even internal ones;
  - there are no queue, in-flight or retry metrics;
  - no ndbinfo table shows the use of `JoinAggStatePoolSize`.
- **Tests:**
  - node failures are tested through ronsql_cli only, not through the RDRS
    retry loop;
  - no test fails an API node in the middle of a CTE query;
  - block tests ID-8 to ID-11 and PK-4b/c (`node_failure_test_plan.md`)
    are written and not run.
- **Retries:** the retry count of ten cannot be configured, and each retry
  runs the whole statement again, subqueries included.

**SQL:**
- **Usual spellings refused by the parser:**
  - `SELECT *`;
  - an alias without AS;
  - `INNER JOIN`;
  - `NOT IN`;
  - ORDER BY an aggregate, and ORDER BY or GROUP BY a position;
  - `OFFSET`;
  - `--` comments and double-quoted strings;
  - column names that are MySQL keywords (`name`, `status`, `type`,
    `value`) without backticks.

  The "Unimplemented keyword" message misleads for INNER, DISTINCT and
  OFFSET.
- **No row-level expressions** in WHERE, GROUP BY or the select list, for
  example `a*b > 100` or `GROUP BY DATE(ts)`. The refusal is classed
  SEMANTIC, not UNSUPPORTED.
- **No DISTINCT and no COUNT(DISTINCT).** A CTE rewrite works.
- **CASE:** one WHEN only, ELSE required. No COALESCE, IFNULL or NULLIF.
- **No parameters on the /ronsql endpoint,** so every request is parsed
  and planned again.
- **Comparisons between tables:** numeric only, so point-in-time joins on
  temporal columns are refused. Join keys must be declared identically.
- **Not supported:**
  - UNION ALL;
  - window functions;
  - RIGHT and FULL joins;
  - CAST;
  - most string and date functions;
  - ENUM and SET columns;
  - returning BLOB, TEXT, JSON or BIT columns.
