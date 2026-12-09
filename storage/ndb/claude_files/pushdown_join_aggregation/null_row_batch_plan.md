# NULL rows of an aggregated outer join or anti-join, in batches

Status: plan approved 2026-12-09. NB-1 and NB-2 built, tested and pushed
the same day (b4d43a7c6ab, 4440af1a5c6, b8932ec2a18, 971ead94a11); Q22
measured in §10. Branch `RONDB-1124-null-batch`, on top of
`RONDB-1124-dfm` (55e74778b06). Line numbers are as of 55e74778b06.

## 1. Goal

**The cost.** An aggregated join whose aggregate leaf is an outer-joined
or anti-joined scan aggregates the parent rows that have no match as
NULL-extended rows. Today DBSPJ sends one JOIN_AGG_NULL_ROW_REQ for each
such row, and DBLQH answers each with a CONF.
- TPC-H Q22's NOT EXISTS has about 1.27k of these rows a query: the
  customers without orders. That is about 2.5k signals, most of them
  between threads.
- The probes of the same leaf travel hundreds of ranges in one
  SCAN_FRAGREQ. The NULL rows go one per signal.

**How much it is** (from `dynamic_first_match_plan.md` §11).
- Fitting DFM off and DFM on with one cost per probe gives:
  - about 1.4 µs per probe;
  - at most about 5.8 ms of the 17 ms of data-node thread time that the
    NOT EXISTS costs per query, for everything else.
- Everything else is mostly the NULL rows.
- It is an upper bound: if DFM's extra round costs something, the probe
  is dearer and the rest smaller.

**The aim.**
- Send the unmatched rows of a batch in signals of up to 32 rows each.
  Q22 then sends about 40 NULL-row signals a query instead of 1.27k.
- The next parent batch waits for the NULL rows' CONFs
  (`T_NULL_ROW_DEFERRED_RESTART`), so one thread gains too.
- **Expected:** Q22 at 8 threads from 179/s to up to about 200/s, if the
  5.8 ms is mostly NULL rows. Measured in §7.

**Who else gains.** Every aggregated join with a scan leaf that is
outer-joined or anti-joined:
- RonSQL NOT EXISTS (RONDB-1167), with and without DFM;
- RonSQL LEFT JOIN aggregation with a scan leaf;
- the mysqld pushed LEFT JOIN aggregation with a scan leaf (the scan query
  of `ndb_spj_robust_joinagg_null_row`).

## 2. How NULL rows are sent today

**DBSPJ, when a leaf batch is complete on all fragments.**
- `scanFrag_aggScanComplete` (`DbspjMain.cpp:17876`) calls
  `handleAggLeafScanComplete` (`:12680`).
- That function:
  1. ORs the fragments' match bitmasks;
  2. skips everything when all ranges matched;
  3. walks the parent rows;
  4. calls `sendJoinAggNullRow` (`:13161`) for each unmatched range.
- There are two walks:
  - parent rows kept in a map: matched through `m_agg_range_corrs`;
  - parent rows kept in a list: in range order.

**`sendJoinAggNullRow`, for each row:**
- expands the leaf's `m_attrParamPattern` from the parent row into a new
  section, with table metadata (and NULL entries for a CTE lookup);
- sends JOIN_AGG_NULL_ROW_REQ (8 words, one section) to the next local
  LQH instance in turn (`m_round_robin_instance`), which may be a query
  thread;
- counts the request in `m_outstanding`, `m_lookup_node_data[own node]`
  and `m_null_row_outstanding` (Uint16), and clears the node's completed
  bit.

**DBLQH, `joinAggNullRowReqImpl` (`DblqhMain.cpp:21189`):**
- rejects the request if the coordinator is down;
- finds the aggregation state by key, or by identity;
- if the SETUP has not arrived, parks the signal, which a flush or the
  200 ms sweeper re-drives;
- copies the section into `cattrInfoBuffer`;
- runs `processNullExtendedRow` with the leaf program named in the
  identity word, evicting a group and retrying when it must;
- answers with one CONF or REF.

**DBSPJ, CONF and REF** (`DbspjMain.cpp:13325`, `:13408`):
- decrement the three counters;
- a REF aborts the request;
- when `m_null_row_outstanding` reaches 0, run the parent batch restart
  that `scanFrag_parent_batch_complete` held back (`:15991`).

**Other callers.** Six other places send one NULL row at a time, as
events arrive, and are not part of v1 (§6):
- a NULL key in `lookup_parent_row` and `scanFrag_nullKeyParentRow`;
- the CTE lookup NULL key, cached miss and REF;
- `propagateNullToAggLeaf`.

## 3. No change between nodes

- DBSPJ sends JOIN_AGG_NULL_ROW_REQ only to LQH instances of its own node:
  `sendJoinAggNullRow` addresses `getOwnNodeId()`, and DBLQH says so at
  `:21189`.
- Both blocks run the same binary, so the new form needs no version gate.
- A parked request keeps its length and its section (`JoinAggParkRec`:
  25 data words, 3 sections), so park, replay and the sweeper's REF work
  as before.
- **The scope.** `SignalScopes.hpp` declares JOIN_AGG_NULL_ROW_REQ
  `NDB_SCOPE_REMOTE_EXCEPT_DEBUG`: Remote, so that tests can send it, and
  open to API nodes in debug builds. `testCteProtocol` (ID-6) sends the
  one-row form directly to DBLQH. A sender other than DBSPJ can therefore
  build a batch, so DBLQH checks the whole batch before it aggregates a
  row (N3) and answers a bad one with REF, never a crash.

## 4. Changes

### N1 The signal (`JoinAgg.hpp`)

- `JoinAggNullRowReq` gains word 8, `rowCount`, and
  `BatchSignalLength = 9`.
  - **Length 8** is today's form: the section is one row.
  - **Length 9** is the batch form: the section is `rowCount` entries of
    `[length][length words of the row]`.
- Limits:
  - `MaxBatchRows = 32`, so that one signal runs about as many rows as
    DBLQH probes per step of a CTE lookup batch (about 23);
  - a batch ends at the row that takes it to 4096 words or more, well
    under `MAX_SIZE_SINGLE_SIGNAL` (7400).
- CONF and REF are unchanged: one per signal.

### N2 DBSPJ: collect the rows of a batch

- **The batch.** A `NullRowBatch` on the stack of
  `handleAggLeafScanComplete`: section i-value, rows, words.
- **`sendJoinAggNullRow` is split into three parts:**
  - **`buildJoinAggNullRow`** appends one row to a section. It does the
    expansion, the CTE lookup NULL entries and error insert 17537.
  - **`sendJoinAggNullRowReq`** sends one request with a section and a row
    count, where 0 means the one-row form. It:
    - finds the state key (CTE or main);
    - fills in the request and picks the instance in turn;
    - counts it.
  - **`sendJoinAggNullRow`** builds one row into a new section and sends
    it with length 8. The six other callers keep it unchanged.
- **`appendJoinAggNullRow`** adds one row to the batch:
  1. append a length word of 0;
  2. build the row;
  3. write its length with `writeToSection`;
  4. flush when the batch has 32 rows or 4096 words.
- **`flushJoinAggNullRows`** sends the batch with
  `sendJoinAggNullRowReq`, then empties it.
- **The walks:** both walks of `handleAggLeafScanComplete` append, and
  flush after the walk. On an error, the function releases the batch's
  section and returns the error, as today. Rows already flushed are
  outstanding and are answered as usual.
- **Statistics:** `ScanFragData` gets `m_statNullRows` (Uint64) and
  `m_statNullRowSignals`. The DUMP 2651 line ends with "; NULL rows %llu
  in %u signals". Both the batch path and the one-row callers count.
- **Error inserts:**
  - 17537 keeps its meaning: it fails the first row, in either form.
    `ndb_spj_robust_joinagg_null_row` covers the batch form through its
    scan query.
  - **17547 (new):** batches of 3 rows as with 17548, and
    OutOfSectionMemory on the first row after a flush, so the request
    fails with rows outstanding.
  - **17548 (new):** at most 3 rows per batch, so that small test tables
    cross the batch boundary.

### N3 DBLQH: run the rows of a batch

`joinAggNullRowReqImpl`:
- **Unchanged up to the state:** the coordinator check, the state by key
  or identity, and parking.
- **One-row form** (length 8): unchanged.
- **Batch form** (length 9 and `rowCount` > 0):
  1. **Copy the section and check it before aggregating any row:**
     - exactly one section, of at most `ZATTR_BUFFER_SIZE` words, copied
       whole into `cattrInfoBuffer` and released, as a CTE lookup batch
       does;
     - `rowCount` ≤ `MaxBatchRows`;
     - the row lengths fill the section exactly.

     If any check fails, send REF with `ZJOIN_AGG_PARENT_DATA_ERROR`
     (1255), or `ZJOIN_AGG_INVALID_SECTION_COUNT` (1261) for a batch
     without its section.
  2. **Aggregate each row** from `cattrInfoBuffer` with
     `joinAggFeedNullRow`: `processNullExtendedRow` with the same leaf and
     the same evict-and-retry as the one-row form, which now uses it too.
     - Eviction uses `cevictBuffer` and the fields of the request are
       already in locals, as today.
     - On the first error, send REF. The rows before it are aggregated,
       but the REF aborts the query.
  3. **Answer:** one CONF for the signal.
- **Error insert 5167 (new):** REF at the second row of a batch, after
  one row has been aggregated.

### N4 What stays the same

- The CONF and REF handlers in DBSPJ: they count signals, and a batch is
  one signal.
- The held parent-batch restart (`T_NULL_ROW_DEFERRED_RESTART`).
- Node failure: `m_lookup_node_data` counts signals per node.
- Parking, replay, and the sweeper's REF, one per parked signal.
- `m_null_row_outstanding` stays Uint16. A batch has at most 4096 ranges
  (`MaxCorrelationId`), so at most 4096 signals in either form.

## 5. Tests

**Existing, unchanged, must pass:**
- `./mtr --suite=ndb_spj ndb_spj_robust_joinagg_null_row` (17537 on
  both queries);
- `./mtr --suite=ronsql_large ronsql_large_mem_leak_errors` (5132 now
  REFs a whole batch);
- the RONDB-1120 park tests in `testNodeRestart` that hold NULL_ROW
  replays (5150, 5148);
- `testExistenceJoinAgg`; `ronsql_not_exists_join` in ronsql and
  ronsql_jit; `./mtr --suite=ndb_opt join_pushdown_default`;
- `testCteNdbApiOuterJoin` (ndb_push_agg); the ronsql_cte_ng4r2 NULL
  tests (`cte_null_key_outer`, `spj_ronsql_e4_case_null`);
- the ronsql and ronsql_cte suites.

**New: MTR `ronsql_null_row_batch`, with a ronsql_jit mirror.**
- **Shapes,** each against mysqld:
  - NOT EXISTS, with DFM on and off;
  - LEFT JOIN with COUNT and SUM over the inner table;
  - a GROUP BY key from the parent.
- **Batch boundaries:** with 17548 (3 rows per batch), unmatched rows per
  leaf batch of 0, 1, 3, 4, 6 and 7, i.e. none, exactly one batch, one
  more, two full ones.
- **The word limit:** a VARCHAR(3000) parent column in the linked row, so
  that a batch ends at 4096 words before 32 rows.
- **17547:** the query fails with 20006 and leaves no DBSPJ request or
  scan behind (the leak checks of `ndb_spj_robust_joinagg_null_row`). The
  next query is right.
- **5167:** the query fails with the REF's error. The next query is
  right.

**Block tests.**
- `testExistenceJoinAgg` gets a case with more unmatched keys than one
  batch holds (over 32), checked against the expected counts.
- `testCteProtocol` gets malformed batches sent directly to DBLQH; each
  must give JOIN_AGG_NULL_ROW_REF 1255, and the node must stay up:
  - `rowCount` over 32;
  - row lengths that end before the section does;
  - a row length that runs past it;
  - `rowCount` 0 with length 9, which is the one-row form and must work.

## 6. Not in v1

- **The six one-row callers.** Their rows come one event at a time. A
  batch for them would wait on the tree node and would have to be
  flushed before every completion check. That is more risk, and Q22 has
  none of these rows.
- **NULL rows fed in DBLQH, without DBSPJ, for a pruned anti-join leaf.**
  When one fragment decides a key, DBLQH knows the key has no match. A
  separate idea.
- **CONTINUEB in DBLQH.** Not needed while a signal has at most 32 rows.

## 7. Measurement (the maintainer runs these)

- Q22, as for `dynamic_first_match_plan.md` §11:
  - `.bench_ronsql @.claude/bench/q22_official.sql 1 100`;
  - `.bench_ronsql @.claude/bench/q22_official.sql 8 200`.
- `DUMP 2651 1` while one query runs: the leaf's line should show about
  1.27k NULL rows in about 40 signals.
- Compare with 179/s and 10.36 ms. If the gain is small, the 5.8 ms was
  mostly the extra round, and the rotor (DFM-2 D4) comes next.

## 8. NB-1 (2026-12-09, b4d43a7c6ab, built and tested)

**Files:**
- `JoinAgg.hpp`: `JoinAggNullRowReq::rowCount`, `BatchSignalLength`,
  `MaxBatchRows`, `MaxBatchWords`.
- `Dbspj.hpp` / `DbspjMain.cpp`:
  - `NullRowBatch`;
  - `sendJoinAggNullRow` split into `buildJoinAggNullRow` and
    `sendJoinAggNullRowReq`;
  - `appendJoinAggNullRow`, `flushJoinAggNullRows`,
    `releaseJoinAggNullRows`;
  - both walks of `handleAggLeafScanComplete`;
  - `m_statNullRows` and `m_statNullRowSignals` in the DUMP 2651 line.
- `Dblqh.hpp` / `DblqhMain.cpp`: the batch form in
  `joinAggNullRowReqImpl`, and `joinAggFeedNullRow` for both forms.
- `ERROR_codes.txt`: 5167, 17547, 17548.

**Deviations from the plan:**
- DBLQH copies the whole batch into `cattrInfoBuffer` instead of reading
  row by row (N3). The batch is at most 4095 words plus one row, well
  within `ZATTR_BUFFER_SIZE`.
- 17547 also makes batches of 3 rows, since one error insert value is
  set at a time and a flush must come before it fires.

**To build and run:** the tests of §5 are NB-2. NB-1 alone needs the
existing ones of §5.

## 9. Steps

- **NB-1:** N1-N3, the error inserts and the statistics (one commit).
  Done, b4d43a7c6ab.
- **NB-2:** the tests of §5. Done, 4440af1a5c6 and b8932ec2a18, with the
  fix 971ead94a11 from the first run (§10).
- Then the measurement of §7. Done, §10.

## 10. Tested and measured (2026-12-09)

**Tests run, all passed** (debug build on the Mac):

```
./mtr --suite=ronsql,ronsql_jit,ndb_push_agg,ndb_push_agg_jit ronsql.ronsql_null_row_batch ronsql_jit.ronsql_null_row_batch ndb_push_agg.testCteProtocol ndb_push_agg.testExistenceJoinAgg ndb_push_agg_jit.testExistenceJoinAgg
```

- The first run failed only on the case id in front of every statistics
  line. mysqltest variable names ignore case, so `--let NB_CASE =
  $nb_case` set `$nb_case` itself, and the environment got `nb_case`,
  not `NB_CASE`. Fixed in 971ead94a11 (`NB_STAT_CASE`, `NB_STAT_RUNS`).
- Every count written by hand before the first run was right: the
  batch boundaries under 17548, 31/32/33/65 rows in 1/1/2/3 signals,
  the word limit at 14 rows in 3 signals, 17547 (RDRS retries 20006),
  5167 (1253), the JIT fallback deltas.

**Q22.** Release build, scale factor 0.2, 2 data nodes, 4 fragments per
table, `.bench_ronsql @file T N` on the official Q22 text with DFM on
(the RDRS default), as in `dynamic_first_match_plan.md` §11. The
afternoon run used the DFM binary, as the release data nodes had not
been rebuilt yet; it shows how far two runs of one binary differ.

| Q22 | 1 thread (100) | 8 threads (200 each) |
|---|---|---|
| DFM, morning (DFM §11) | 10.36 ms (96/s) | 178.8/s, avg 44.5 ms |
| DFM, afternoon | 11.02 ms (91/s) | 170.8/s, avg 46.6 ms |
| NB-1 | 10.88 ms (92/s) | 181.4/s, avg 43.9 ms |

RonSQL phases, average in ms, main query (`firstbatch`) / AVG statement
(`subquery`):

| Q22 | 1 thread | 8 threads |
|---|---|---|
| DFM, morning | 6.4 / 3.8 | 29.6 / 14.7 |
| DFM, afternoon | 6.75 / 4.00 | 30.83 / 15.52 |
| NB-1 | 6.81 / 3.81 | 29.30 / 14.32 |

- **The gain is within the noise.** The two DFM runs differ by 4.5% at
  8 threads. NB-1 is 1.5% above the better one and 6.2% above the other.
- **One thread does not gain.** The main query takes 6.81 ms against
  6.75 and 6.4 ms. Waiting for the NULL rows' CONFs before the next
  parent batch did not cost measurable latency.
- **What the NULL rows cost.** Cluster time per query under load
  (1 / throughput at 8 threads) went from 5.59 or 5.86 ms to 5.51 ms,
  so the 1.27k request/confirm pairs were at most about 0.1-0.35 ms of it.
  The anti-join costs 2.11 ms (DFM §11). The aim in §1 (up to about
  200/s) assumed the 5.8 ms of thread time left after the probes was
  mostly NULL rows. It was not.
- **The rest of the 5.8 ms is elsewhere:**
  - the extra round of a DFM batch;
  - the copy of the key section in `removeMatchedKeys`;
  - uneven probes per fragment: on each node, round 1 of the node's
    requests lands on the same fragments in every query. DBSPJ already
    offsets each request's fragment list by its root fragment
    (`execDIH_SCAN_TAB_CONF`), so the four requests start on four
    fragments. The rotor of DFM-2 D4 would only move the heavy ones from
    query to query; it was not pursued (2026-12-09);
  - the error of the one-cost-per-probe fit itself.
- **Kept anyway:** about 2.5k signals a query become about 80, and no
  cost was measured. Shapes with more NULL rows per probe than Q22, such
  as a LEFT JOIN aggregation with many misses, may gain more; that is
  not measured.
- **Not taken yet:** the DUMP 2651 line of Q22 itself. The MTR test
  checks the counts on its own tables. To see them on Q22:

  ```
  ndb_mgm -e "ALL DUMP 2651 1"
  .bench_ronsql @/Users/mikael/mysql_trees/rondb_2610_main/.claude/bench/q22_official.sql 1 1
  ndb_mgm -e "ALL DUMP 2651 0"
  ```

  Each "aggregated table" line of the orders index should show about
  320 NULL rows in 10 signals, about 1.27k rows in about 40 signals a
  query.
