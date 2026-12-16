# RONDB-1124 exec fixes: status and outstanding work

Date: 2026-11-30. Branch `RONDB-1124-ronsql-fixes` on `origin`
(https://github.com/mronstro/rondb), pushed at `23fbf1853b1`; it has no PR
yet. It starts at `9ccc3cd1c7c`, the merge of PR #1241 (logicalclocks/rondb,
base 26.10-main, branch `RONDB-1124-exec-fixes`) on 2026-11-27; PR #1231
was merged on 2026-11-18. Do not commit to `RONDB-1124-exec-fixes` any
more. The open analysis bugs 8, 9, 11
and 12 and three gaps of §4.2 were fixed on 2026-11-24, one commit each
(§2, §3). On 2026-11-25 most of what those fixes left open was fixed too
(§3, §4), the JOIN_AGG and CTE signals got signal scopes (§3.5), and a
collision of error insert 5160 was resolved (§3.6). One candidate cause of
the `ronsql_join` Test 3 abort in the NDB API is fixed (§3.7). On
2026-11-26 and 2026-11-27 a review of the executor closed most of the
remaining raw-API gaps of §3.4, §4.1, §4.2 and §4.3, the other two
candidates of §3.7, a race in the eviction of a join aggregation group, and
four test bugs (§3.8). After the merge of #1241, the new branch got tests
for the untested paths of those fixes, T1 of testSpjMalformed created
through mysqld, and three fixes for failures in test runs (§3.8). From
2026-11-27 to 2026-11-30 it got star aggregation Phase 1a, the fanout plan
and its phase F0, and two DBSPJ fixes for failures that F0's tests found
(§3.9); §4.4 lists what is still open.

This file is the starting point for whoever continues the work. It records:
- what the analysis in `dblqh_ronsql_analysis.md` found;
- what has been fixed, and in which commits;
- what is still open, with current code locations.

That report's line numbers are from `50eb491eb3f` and have moved; use the
locations given here. The status column of its table is not updated; the
table in §2 below is the current status.

Since then the RonSQL executor review fixes (F-1, C-2, D-1 and O-1, branch
`RONDB-1124-lqh-fix2`) have been rebased onto this branch, and one session
continues both lists. Their status is in `../ronsql_executor/README.md`.

## 1. How to work on this

- **Builds and tests.** The maintainer runs every build and test. Do not run
  `cmake --build`, `make`, `mtr`, `ctest` or test binaries yourself. Instead,
  give the exact commands and say what to look for in the results.
- **One change at a time.** New features and new tests: build each in a
  worktree under `rondb_2610_main/.claude/worktrees`, show it with its diff
  and an explanation, and commit it to the branch only after the maintainer
  approves it ("approve, but change X" means make X and commit without a
  second review). A fix for a failure the maintainer has hit (a pasted test
  failure or crash) goes straight into the tree as a commit so that it can
  be rebuilt and tested, and its diff goes in the reply. Every change is
  shown. Push only when the maintainer says so.
- **Commits.** Subjects use the `BLOCK: description` style (e.g.
  `DBLQH: ...`, `DBTUP/NDBAPI: ...`, `RonSQL: ...`). The body explains the bug,
  the fix and the new test, and ends with the `Co-Authored-By:` line from the
  session's instructions. Make one commit per bug, with its tests.
- **Error inserts.** These numbers are free next, as recorded on the "Next"
  lines in `storage/ndb/src/kernel/blocks/ERROR_codes.txt`:
  - DBTUP 4048;
  - DBLQH 5165. A DBLQH number can also be taken by an entry outside
    the RONDB-1124 block of `ERROR_codes.txt`: check with
    `git grep -w <n> storage/ndb/src/kernel` before taking one;
  - DBTC 8135 / 8322 (RonDB);
  - DBSPJ 17544.

  Update the "Next" line in the same commit as the new insert.
- **Never commit** `debug_build/`.
- **MTR conventions:**
  - A RonSQL test compares RonSQL with MySQL through
    `suite/ronsql/include/ronsql_compare.inc`, usually with
    `--let $strict_diff=yes`.
  - Every new `ronsql`, `ronsql_cte` or `ndb_push_agg` test also gets a
    mirror in the matching `_jit` suite. The mirror is a short `.test`
    that sources the original and pins the JIT fallback delta; see
    `mysql-test/suite/ronsql_jit/t/ronsql_cte_minmax_string_redist.test`.
  - Raw-signal hardening tests go in
    `storage/ndb/test/ndbapi/testSpjMalformed.cpp` (cases P1..P61, Q1..Q5,
    S1..S2), each with an MTR wrapper in `mysql-test/suite/ndb_spj/t/`
    (`test_spj_malformed_pNN.test`, `test_tc_queue_flag_qN.test`,
    `test_signal_scope_sN.test`). The program creates no table: T1 is
    `test.t1`, which `suite/ndb_spj/include/spj_malformed_case.inc`
    creates through mysqld before the control and drops after the case
    (P46 / P49 scan its ordered index PRIMARY), and a table a case needs
    besides T1 is created by its MTR wrapper the same way, as
    `test_spj_malformed_p53` does. The program looks them up
    (`lookupMysqlTable`).
  - A test that runs `ndb_mgm` writes its output to its own
    `$MYSQLTEST_VARDIR/tmp/<test>_mgm.log` and removes it, never to the
    shared `$NDB_TOOLS_OUTPUT` (`ndb_testrun.log`): check-testcase fails
    the test that creates that file, or the one that removes it after an
    earlier test left it.
  - DBLQH protocol tests go in `testCteProtocol` and `testNodeRestart`
    (NF-*, PK-*, ID-*, TD-*).
- **Regression set** after a kernel change in this area:
  ```
  ./mtr --suite=ndb_spj
  ./mtr --suite=ndb_push_agg,ndb_push_agg_dist,ndb_push_agg_jit
  ./mtr --suite=ronsql,ronsql_jit,ronsql_cte,ronsql_cte_jit,ronsql_cte_ng1r3,ronsql_cte_ng2r2
  ./mtr ndb.ndbapi_agg_test
  ```
  Add `ronsql_cte_ng2r3,ronsql_cte_ng4r2` and `ronsql_large` for
  redistribution or finalize changes. Add `ronsql_cte_jit_census` for
  anything that touches the JIT glue.

## 2. Status of the analysis bugs (`dblqh_ronsql_analysis.md` §1)

| # | Bug | Status | Commit(s) |
|---|---|---|---|
| 1, 1b, 1c | CASE arms of different types share a typed slot; conditional Mov; string/numeric CASE MIN/MAX crash | Fixed | `f5768de93da` (+ `c57d796fafa`, `ed759e4eb0f` found by its test) |
| 2 | GREATEST/LEAST on a LEFT JOIN NULL-extended row takes the THEN path | Fixed | `f3374e1ee59` |
| 3 | Eviction retry fails the `read_length` entry check | Fixed | `6b932cc61ef` |
| 4 | CTE_SCAN drops rows that overflow the output buffer | Fixed | `055d717c40c` |
| 5 | `const_cast` on a const `CteLookupReq` | Fixed | `5a34a12df76` |
| 6 | 16-bit `key_len<<16 \| val_len` packing unchecked | Fixed | `aa79a8b37e5`, then `b8116dc6e4b` and `9346d8ecc48` (fragmented sends) |
| 7 | COMPLETE merge failure bypasses `abortCteRedistribution` | Fixed | `58156514912` |
| 8 | Coordinator-liveness rule differs between sites | Fixed | `cdbadd5edd7` |
| 9 | `JOIN_AGG_SEND_CONF` has no identity/phase check | Fixed | `e5a36af6839` |
| 10 | Scalar CTE_SCAN feed retries eviction only once | Fixed | `e49a3cfd846` (+ `c1a9d9c9b88`, which rebuilds the feed row after an eviction) |
| 11 | FINAL_REP dropped when the park pool is exhausted | Fixed | `5a6a60f37de` |
| 12 | Linked-buffer walks with uneven bounds checks | Fixed | `5bbc88fc296` |
| 13 | Single-table pushed scan stops the node when `Init` fails | Fixed | `d9aac889f01` |
| 14 | Aggregation programs from the API not validated | Fixed | `8878794d1fd` |
| 15 | Multi-leaf string MIN/MAX side table indexed by the leaf-local slot | Fixed | `6c79ad0f0e4` |
| 16 | Null charset on string slots created by redistribution | Fixed | `9a0fffe7475` |

New error codes and inserts added by these fixes:
- error insert DBTUP 4046 (bug 13): fails the pushed interpreter's `Init` as
  if QueryMemory ran out;
- 1256 `ZJOIN_AGG_RESULT_TOO_LARGE`, now only for the 16-bit length limit;
- `kErrMixedStringCaseArms` in `NdbAggregator`;
- error insert DBLQH 5161 (bug 8): PK-8b, 5150 for a parked SCAN_FRAGREQ
  (5160 until `af5143543a0`, §3.6);
- 1873 `ZAGG_GROUP_TOO_LARGE` (`66f0cea92cd`): a group whose key and slots
  do not fit one 32 KB query memory chunk, a permanent error;
- `kErrTooBigGroupKey` in `NdbAggregator`: a GROUP BY key over 65535 bytes;
- error insert DBLQH 5162 (`97adebdcf15`): ID-10b, the send batch byte
  limit from the extra value;
- error insert DBLQH 5164 (`71440369013`): a CTE group's key taken one
  word short in `buildCteLinkedBuffer` (testCteProtocol OV-3);
- error insert DBLQH 5163 (`8ce1fe1b401`): one aggregate group counted in
  the COMPLETE_CONF but not sent (testJoinAggNdbApi Test 25);
- error insert DBTUP 4048 (`bb2930940bb`, 4047 until the merge of 26.02): read the parameter area of a
  scan that is not from DBSPJ as per-range blocks all the same (P46);
- error insert DBTC 8320 (`81e0f764713`): send the pure EndOfData of a
  join aggregation twice, as DBTC does when a close crosses it
  (testJoinAggNdbApi Test 26);
- `kErrStringArithmetic` in `NdbAggregator` (`3e163568ac7`) and the RonSQL
  refusal "Arithmetic on string columns is not supported." (`25c152abe89`);
- `JIT_BRIDGE_EMBEDDED_NO_OUTPUT` (10, `917434677ee`): an embedded block
  with a path that ends without output 0 runs on the interpreter;
- a missing interpreter parameter fails with 876
  (`ZOUTSIDE_OF_PROGRAM_ERROR`, `75b7d80d4ba`), where it gave 99;
- error insert DBTC 8323 (8321 until the merge of 26.10-main, which
  took 8321 and 8322): hold the end of the next main join
  aggregation until the API's close of it, end the scan then, and hold
  DBTC's "Confirming scan close" answer until the API's next SCAN_TABREQ
  or TCRELEASEREQ on that ApiConnectRecord (testJoinAggNdbApi Test 27);
- DBUG keyword `ndb_query_close_nodefail_at_end` (NDB API,
  `NdbQueryImpl::closeTcCursor`): a close wait that made every worker
  final reports a node failure (testJoinAggNdbApi Test 28).

Bug 14 adds `AggInterpreterBase::checkProgram`, which runs:
- in `DblqhProxy::execJOIN_AGG_SETUP_REQ` for every leaf, before the
  optimizer and the JIT;
- in `Init`.

Programs that fail it are refused:
- a join aggregation setup with `JOIN_AGG_SETUP_REF` 20002;
- a single-table scan with 1868.

Bug 14 also added a per-row DECIMAL size check, which returns 1863.

## 3. Analysis bugs fixed on 2026-11-24, and what they left

Each fix has its own commit and test. What the fixes found and left open,
and what of that was fixed on 2026-11-25:

### 3.1 Bug 8 (`cdbadd5edd7`): one coordinator-liveness rule
- `Dblqh::joinAggCoordinatorDown(ref)` is the only liveness check, at
  seven sites (the analysis missed `cteScanAggFeed`). A DBTC coordinator is
  down when this instance's host record says ZNODE_DOWN, which is ordered
  with the reclaim, or when its transporter is not connected. Non-DBTC
  references (block tests) are never down; an out-of-range DBTC node id
  is down instead of failing `ptrCheckGuard`.
- Test: PK-8b (`testNodeRestart -n CteCoordinatorDiesParkedScanReplay`,
  `ndb_cte.cte_nodefail_coordinator_scan_replay`, error insert 5161). PK-8
  now also ignores `m_connected` for its replay.
- Open: the LQHKEYREQ guard uses the same helper but has no deterministic
  test with `m_connected` ignored.

### 3.2 Bug 9 (`e5a36af6839`): SEND_CONF accepted only for the paused send
- `execJOIN_AGG_SEND_CONF` drops a CONF unless the state is
  WAITING_SEND_CONF in its owner LDM (not a query block) and senderRef,
  senderData and requestId match the recorded COMPLETE.
  `continueJoinAggSend` returns on a released or aborting state. No signal
  change. Test: ID-9 in `testCteProtocol`.
- Fixed on 2026-11-25:
  - `97b0ad31b41`: the flow control counted every group of the send
    (`num_result_rows`, which also holds the groups evicted during the
    scan), so after the first batch every group cost a SEND_REQ/CONF
    round trip. A batch now counts its own groups, `send_batch_rows`,
    which the COMPLETE_REQ and each accepted SEND_CONF start at 0.
    Test: ID-10.
  - `97adebdcf15`: a batch also ends at MAX_SCAN_BATCH_SIZE (512 KB) of
    group records, `send_batch_bytes`, also started at 0 with each batch.
    resultBytes in SEND_REQ and COMPLETE_CONF is the bytes of a batch.
    Test: ID-10b (error insert 5162 sets the limit).
  - `773bc784a0e`: a keyed COMPLETE_REQ is checked against the state's
    transid and identWord (the CANCEL_REQ rule): another query's gets
    COMPLETE_REF 1251, a duplicate of the state's own query is dropped,
    and the ndbassert is gone. The owner forward keeps the received
    signal length. Test: ID-11.
- Open: `m_cte_complete_*` are reset at seize for CTE states only;
  harmless today.

### 3.3 Bug 11 (`5a6a60f37de`): a FINAL_REP that cannot park is answered
- The receiver has no state to abort, so it answers the sender with an
  error FINAL_REP (1275) by identity; the sender aborts and its
  COMPLETE_REF fails the query. An error report is never answered back.
  Test: PK-4b in `testCteProtocol` (two data nodes,
  `ndb_push_agg_dist.testCteProtocol_pk4b`); `testCteProtocol -n <case>`
  runs one case.
- Fixed on 2026-11-25 (`e553094416b`): the placeholder sweeper
  (`Dblqh::joinAggParkSweep`) dropped a parked success FINAL_REP. It now
  answers it as the park failure does, with 1274; both use
  `Dblqh::failUndeliveredJoinAggFinalRep`. The sweep delay went from
  10 ms to 200 ms (`JOIN_AGG_PARK_SWEEP_DELAY_MS`), so a SETUP that is
  only late no longer fails the query; 5139 now sends its SETUP_REF after
  1 s. Test: PK-4c (`ndb_push_agg_dist.testCteProtocol_pk4c`).
- Open: with DBTC, the late node's own COMPLETE usually parks on the same
  placeholder and its COMPLETE_REF already fails the query; PK-4c drives
  the other order by hand. Node-failure tests may now see 1274 from this
  source (NF-11, NF-12 and the 14359 case accept it).

### 3.4 Bug 12 (`5bbc88fc296`): one checked linked-buffer walk
- Not only defence in depth: an NI_ATTR_LINKED pattern may hold P_DATA
  tokens, which DBSPJ copies verbatim into the linked buffer, so an API
  node chose it word for word and the GROUP BY walk copied past the
  18000-word read buffer. `CteLinkedAttr::linkedEntryAH()` serves all nine
  walks; `Dblqh::parseCteAttrInfo()` the five AttrInfo header parses.
  Test: testSpjMalformed P35.
- Fixed on 2026-11-25, all reachable from an API node:
  - `519404769c7`: `handleReadLinkedColumnToReg` and
    `ndb_jit_h_load_linked_col` read an entry shorter than its type
    (`CteLinkedAttr::linkedColumnBytes`) as NULL, or take the per-row
    fallback. Test: P40.
  - `215d89048a5`: `buildCteLinkedBuffer` checks every GROUP BY key entry
    and every slot against the end of `cevictBuffer` and returns false
    (1265 / 1268) instead of writing past it or the `ndbrequire`.
    Test: OV-2 in `testCteProtocol`.
  - `27ee6ce3ca3`: `interpreterStartLab` sums the five header lengths in
    64 bits; a wrapped header fails with 882. Test: P41.
- What those three fixes left was done as well:
  - `4a8d69b4948`: the NULL-row evaluator (`evalEmbeddedForNullRow`)
    reads a short entry as NULL too, by the same
    `CteLinkedAttr::linkedColumnBytes` rule. Test: P48 (an outer join's
    NULL-extended rows).
  - `823e7cdd38d`: the JIT half of `519404769c7` is tested: P48's compare
    of a linked BIGINT with a constant compiles, a 4-byte entry falls
    back to the interpreter, reads NULL and fails the row (1872), where
    the JIT used to decode 8 bytes and count it.
    `ndb_spj.test_spj_malformed_p48_jit` checks `ndbinfo.jit`.
  - `71440369013`: OV-3 reaches the GROUP BY key check of `215d89048a5`
    (a CTE grouped by two BIGINTs with no aggregate slot, so the key
    ends the row; error insert 5164 makes a key entry claim more than
    the key holds).
  - `26554f04acf`: `Dbtup::scanCopyAttrinfo` and `nextAttrInfoParam`
    (rewritten for RONDB-1044, not upstream code) checked the parameter
    blocks of a multi-range interpreted scan with `ndbassert` only, and
    summed the header in 32 bits: at each new range
    (`Dblqh::accScanConfScanLab`) a release node could read or memmove
    outside `cinBuffer`, reachable by any API node with an interpreted
    range scan of two or more ranges (or through DBSPJ). Now the header
    is summed in 64 bits, every block must lie within the parameter
    area, and the scan fails with 882. Test: P46.
- Fixed on 2026-11-26:
  - `bb2930940bb`: an NDB API multi-range scan whose program has
    subroutines had its subroutine code read as parameter blocks from
    range 2 on (so did upstream WL#14388, within the section) and failed
    with 882. DBTUP now takes per-range blocks only for a SCAN_FRAGREQ
    from DBSPJ; any other scan runs every range with the whole area.
    Test: P49; P46 keeps its block checks under error insert 4048.
  - `1b5a0262a58`: DBSPJ refuses API words for header word 4 (the
    subroutine part of a PI_ATTR_INTERPRET program, 20005; a pattern of
    an NI_ATTR_INTERPRET node without NI_ATTR_LINKED, 20004), which hit
    `ndbassert(false)` in a debug node and an `ndbrequire` in a release
    node for an NI_ATTR_LINKED leaf. Test: P50.
- Open: an outer-joined aggregation lookup leaf sent as raw signals
  (P48's first half) has not been seen to run.

### 3.5 Signal scopes for the JOIN_AGG and CTE signals (`9ff48bcde6a`)
- None of the 29 JOIN_AGG_* and CTE_* GSNs had an entry in
  `SignalScopes.hpp`, so a release data node ran their handlers for an
  API node too (the FINAL_REP `ndbrequire(senderNodeId <
  ABS_MAX_NDB_NODES)`, bug 9, the keyed COMPLETE_REQ, direct CTE_LOOKUP /
  CTE_SCAN). Now: Local for JOIN_AGG_NODE_FAIL_REP and
  JOIN_AGG_NULL_ROW_CONF / _REF; Remote for the replies to DBTC and DBSPJ
  and DBTC <-> DBSPJ; NDB_SCOPE_REMOTE_EXCEPT_DEBUG for the twelve the
  block unit tests send from an API node. A release node drops these from
  an API node (violation 32, Tier A). Tests: S1, S2 (S2 release only).
- A new block test that sends another of these from an API node needs
  its entry changed to NDB_SCOPE_REMOTE_EXCEPT_DEBUG.

### 3.6 Error insert 5160 was taken twice (`af5143543a0`)
- RONDB-1146 (`db2236f6e87`) took DBLQH 5160 (a delayed COMMIT, testNdbApi
  `UkCommittedReadCommitRace`) outside the RONDB-1124 block of
  `ERROR_codes.txt` without moving its "Next DBLQH" line, and bug 8's
  PK-8b took 5160 again. PK-8b now uses 5161. Check a number with
  `git grep -w` before taking one (§1).

### 3.7 `ronsql_join` Test 3: `assert(m_finalWorkers < getWorkerCount())`
- The abort (2026-09-14, once in 21 runs, no trace kept) is a second
  termination of the pushed scan in the API. A join aggregation ends with
  the aggregate SCAN_TABCONF, which promises the aggregate rows, and the
  pure EndOfData, which makes every worker final; the application thread
  then waits for any promised rows still missing.
- Fixed (`8ce1fe1b401`), candidate 1: when that wait ended in a timeout
  or a node failure, `NdbQueryImpl::awaitMoreResults` called
  `setFetchTerminated`, which requires a worker that is not final, so a
  debug API aborted. Now it only records the error (4008 / 4028). Test:
  testJoinAggNdbApi Test 25 (`ndb_push_agg.testJoinAggNdbApiMissingRows`,
  error insert 5163 plus `ndb_reduced_api_protocol_timeout`).
- The other two candidates are fixed too (2026-11-26):
  - `2ce87f392be`: `closeTcCursor`'s two waits called
    `setFetchTerminated` on a failed wait even with every worker final;
    `NdbQueryImpl::setWaitFailed` now holds the rule of `8ce1fe1b401` for
    all waits. No test: nothing can make the TC node's disconnect fall
    into the poll that delivers the final EndOfData.
  - `81e0f764713`: a close that crosses DBTC's own end of the scan gets a
    second pure EndOfData ("Confirming scan close"). With every worker
    final it is dropped (`execCLOSE_SCAN_REP` returns false), `close()`
    detaches the query under a PollGuard, a scan transaction with no
    scanning query drops it instead of asserting, and a close sent after
    a receive timeout force-releases the scan transaction, so the stale
    EndOfData cannot end the next scan on a reused connection (the RDRS
    candidate). Test: testJoinAggNdbApi Test 26
    (`ndb_push_agg.testJoinAggNdbApiDupEndOfData`, debug only, error
    insert 8320); the reused-connection case has no test.
- Open: which candidate caused the 2026-09-14 abort is not known; all
  three are fixed. If it comes back, the way to find out is a trace of
  the API's scan events per query (confs, EndOfData, REFs, waits,
  closes) dumped before the assert, while Test 3 runs a few hundred
  times.

### 3.8 Fixes of 2026-11-26 and 2026-11-27

One commit each, with its test. Kernel hardening against raw API input
(all tested by testSpjMalformed with every data node started, MTR wrapper
`ndb_spj.test_spj_malformed_pNN`):
- `1b5a0262a58`, `bb2930940bb`: §3.4.
- `e226cead16a`: a GROUP BY key whose VARCHAR / LONGVARCHAR length prefix
  runs past its value (linked entries, CTE_LOOKUP keys) is refused before
  `hashKeyFull`, `findInBucket`, `singleRowCteProbe` or the CTE ORDER BY
  top-N reads past it or fails a `require` (1869, CTE_LOOKUP_REF 1265,
  DBSPJ 20002). Tests: P52, `gb_hash_table-t` (`b2fe392c06f`).
- `db7f5dce700`: `handleBranchAttrOp` and its JIT mirror refuse a compare
  value that `check_compare_values` refuses (a VARCHAR prefix past the
  value, a NaN FLOAT / DOUBLE, a wrong size) with 40. Test: P53.
- `10fa2b555cd`: `checkAggSlotKinds` refuses arithmetic, SUM, AVG or a
  typed MIN / MAX of a string register and two different aggregates of
  one slot; per row, `minMaxString` refuses a value of another string
  type than its slot's, `kOpMov` copies the string capture,
  `kOpSetRegNull` zeroes the value, `loadColumnTypedFromBuf` refuses a
  short value or a prefix past the value (1866), and AggInterpreter
  refuses a `kOpLoadCol` of another type than the column's. Tests:
  P54 (a-c), P55, P56.
- `b306c658e03`: a column id past the table in an aggregation program
  (kOpLoadCol, GROUP BY, a JIT scan filter's attribute) fails with 879
  instead of an ndbassert, and `initGBTypes` no longer reads the
  descriptor array past the table. Test: P54 (d).
- `9d013e4d714`: `publishGBTypes` refuses a GROUP BY column whose type
  has no compare function (BLOB, TEXT, undefined, unknown) with 1869;
  `checkGroupKey` and `compareGroupsByOrderSpec` pick their columns with
  one helper, `orderGroupByType`. Tests: P59, NdbSqlUtil-t.
- `a35f780b3f0`: `validateEmbeddedProgram` refuses an embedded branch of
  offset 0 (a branch to itself, which held the LDM thread), and
  `interpreterJumpTable` refuses a program counter that does not move
  forward. Test: P57, bridge_tests T72f-g.
- `aa81e153e77`: `validateEmbeddedProgram` refuses a branch into the
  operand words of an instruction and an instruction past the end of the
  program, for every opcode; the JIT bridge refuses such a branch
  (`JIT_BRIDGE_MALFORMED`); `interpreterNextLab` checks the program
  counter before it fetches. Tests: P58, bridge_tests T72h-k.
- `75b7d80d4ba`: every multi-word interpreter instruction checks its
  operand words against the end of its program, and
  `lookupInterpreterParameter` is bounded by the subroutine section, both
  failing with 876. Tests: P60 (a-m), bridge_tests T87a-j.

JIT (`ndb_jit_bridge.c`; each refused program runs on the interpreter):
- `917434677ee`: §4.3, an embedded block with a path that ends without
  output 0. Tests: bridge_tests T86a-e, P40 with the JIT
  (`test_spj_malformed_p40_jit`).
- `d950f587d15`: an embedded read of a register that a path did not write
  (`JIT_BRIDGE_REG_NOT_LOADED`). Tests: T86f-i, P51 and
  `test_spj_malformed_p51_jit`.
- `0860e7af007`: a branch onto an output block's WRITE, or between its
  LOAD_CONST16 and the WRITE. Tests: T86j-k.

NDB API and RonSQL:
- `2ce87f392be`, `81e0f764713`: §3.7.
- `3e163568ac7`: `NdbAggregator` refuses arithmetic on a register whose
  last load is a string (`kErrStringArithmetic`), and the constant loads
  refuse a register number of 8 or more. Test: NdbAggregatorMerge-t.
- `25c152abe89`: RonSQL refuses arithmetic on a string column while
  planning. Test: `ronsql.ronsql_string_arithmetic` (no JIT mirror: no
  program reaches a data node).
- `8de5c290363`: the ScanTabReq flag setters clear the bit when passed 0
  (P46's control had gone to DBSPJ).

Found by test runs:
- `b6f0f91c2c2` (DBLQH): with MUTEX_BASED feeders,
  `sendEvictedAggGroup` evicted a group and counted `m_rows_sent`
  without the interpreter's lock, so an eviction could free a group
  another LDM thread was accumulating into. It now holds
  `lockFeederMutex()` around both. Every eviction was affected, not only
  the error inserts. Found by `ronsql_large.ronsql_large_mem_leak_errors`.
- `27f1c908f75`: Test 26 executed a query definition whose tables
  `runAndVerifyT14Query` had invalidated (SIGSEGV in the test program).
- `10c4f5f628b`, `b1500fc831d`: `testJoinAggNdbApiDupEndOfData`,
  `ndb_join_pushdown_agg_evict`, `ndb_pushdown_agg_drain` and
  `ndb_pushdown_agg_init_fail` keep their `ndb_mgm` output out of
  `ndb_testrun.log` (§1).
- `2ef4f179545`: TPC-H Q9 is skipped again in `rdrs2-ronsqltpch`: its
  aggregation reads sibling branches that are not ancestors of the
  aggregation leaf, which RonSQL refuses at prepare. Supporting it is the
  next phase, F-fanout in `cte_fix_plan.md`.
- `e54961447c6`: P53's table is created through mysqld;
  `75ae88908de`: clang's `-Wstring-concatenation` in testSpjMalformed.

Also on the branch, outside this list: `aa73f997980` (NdbReceiver calloc
argument order, GCC 14), `d72c9437333` (aarch64 JIT veneer for a far
helper), `0a84882d297` (TRPMAN state for CLOSE_COMREQ before READ_CONFIG).

After the merge of #1241, on `RONDB-1124-ronsql-fixes`. Tests for the
untested paths of the fixes above (details in §4.4):
- `a7ed6e15f1c`, `2d2348f99c0`: testSpjMalformed no longer creates T1
  through the NDB API. `spj_malformed_case.inc` creates `test.t1` through
  mysqld, the program looks it up on database `test`, and P46 / P49 scan
  its ordered index PRIMARY.
- `ec7d6569aa1`: P61, the single-table paths of `b306c658e03` and
  `9d013e4d714`.
- `87e22a67135`: testCteNdbApiFilter Tests 36-39, the CTE_LOOKUP and CTE
  ORDER BY paths of `e226cead16a`.
- `78a8c325332`: testCteProtocol CK-1, a raw CTE_LOOKUP_REQ key entry
  past the key.
- `25a0544e76b`: DBTC error insert 8321 (now 8323) and testJoinAggNdbApi Test 27
  (`2ce87f392be`). `completeJoinAggMainScan` is split out of the main
  scan's end so that the insert can hold it.
- `3790251ea75`: DBUG keyword `ndb_query_close_nodefail_at_end` in
  `NdbQueryImpl::closeTcCursor` and testJoinAggNdbApi Test 28 (case (c)
  of `81e0f764713`).
- `20aec88d105`: testJoinAggNdbApi printed stale "OK" lines for Tests
  23-29 that ran no test.

Found by test runs:
- `0bbb9ca0b8b`, `3538c2c0598`: the raw-signal collectors of
  testJoinAggSpj (Test 8 lost groups), testStarJoinAggSpj,
  testOuterJoinAgg, bench_q12_dbtc and bench_q9_dbtc stopped at the
  aggregate SCAN_TABCONF with EndOfData. That conf comes from DBTC, while
  the rows are TRANSID_AI signals from the LDM threads, so a row can
  arrive after it: usually a group that a non-owner LDM thread evicted
  late in the scan (error insert 4041). They now collect until the rows
  announced in the conf's op area (`d[6]`) are in, as the NDB API and
  testCteDbtc do. bench_q9_dbtc also adds each batch's groups to its
  total.
- `5a833c08c77` (ndbcluster): `ndb_quota.ndb_basic` got warning 1013
  "index stats (RPK) for key PRIMARY: unexpected error 4721". After an
  initial cluster start, the binlog thread's `ndb_index_stat_restart()`
  clears the allow flag, but a stats round that is already reopening the
  stats tables then set it to true again, so the startup wait in
  `ha_ndbcluster.cc` saw the setup as complete while the restart was
  still pending. The restart now also sets an atomic restart flag. The
  stats thread clears it when it starts over, keeps the allow flag false
  while the flag is set, and `is_setup_complete()` waits for it.

### 3.9 Features and fixes of 2026-11-27 to 2026-11-30

Features (§4.4 has their open phases):
- `7edfdbcb1f2`: star aggregation Phase 1a, TPC-H Q9
  (`star_schema_chain_plan.md`).
- `fc76d6f812c`, `a30d4c37cfe`: the fanout plan
  (`storage/ndb/docs/partition_hash_fanout_join_plan.md`) and phase F0,
  its findings (plan §8) and tests: `ndb.ndb_partition_hash_fanout_spj`,
  `ronsql_cte_dd_fanout_join` ×5 and
  `ronsql_cte.ronsql_cte_dd_pruned_left_null`.
- `23fbf1853b1`: the first recordings of those tests and of
  `ronsql_cte_dd_star_agg` ×5.

Found by F0's tests:
- `415e660f4b5` (DBSPJ, N1 of plan §8.3): `scanFrag_parent_row`
  returned on a NULL in the key built from a prune pattern before the
  code that sends the NULL-extended row of an outer-joined aggregate
  leaf, so a LEFT JOIN aggregation whose leaf is a child scan pruned per
  parent row lost every parent row with a NULL join key (COUNT(*) too
  low). Both NULL branches now share `scanFrag_nullKeyParentRow()`.
  Exists on ordinary tables, not only fanout ones. Found by
  `ronsql_cte_dd_pruned_left_null` pl-2.
- `57d5ae5a34f` (DBSPJ, DBTC, DBDIH, NDB API), replacing the refusal of
  `a1f49d313a5`: the first scan of a CTE body scanned, in each worker,
  the fragment with the worker's fragment id of the main query's table,
  on its own node. A CTE body table with fewer fragments stopped every
  data node (`ndbrequire` in `Dbdih::getFragstore`), one with more was
  partly not scanned, one with other node groups was refused by DBLQH
  (1231). Now each worker scans a share: fragment f goes to the worker
  holding main-table fragment f % R (R from the new
  `Dbdih::dihGetPartitionCountCanFail`); the scan is prepared through
  DIH like a child scan and can be empty. The NDB API no longer prunes
  a query with CTEs, DBTC refuses a pruned one (290), and
  `scanFrag_dropPruneKey` drops the prune key of the main query's first
  scan and of a CTE body's first scan (with several fragments per
  worker the main scan's key info was released after the first). The
  design is in `cte_architecture.html` §13.4. Found by
  `ronsql_cte_ng{1r3,2r2,2r3,4r2}.ronsql_cte_dd_fanout_join` fj-9;
  fj-11 to fj-13 were added with the fix.
- `a5a05d8c496`: the vm unit tests (CountingPool-t, Rope-t and others)
  link `SimulatedBlock` without DBDIH and need a stub of the new DBDIH
  function in `vm/test_context.cpp`.

## 4. Gaps left by the fixes

### 4.1 RonSQL (the next session's area)
- **WHERE arithmetic on LEFT JOIN NULL-extended rows: fixed.** A filter
  over two INNER-joined tables above a LEFT-joined leaf, e.g.
  `WHERE a.x + 1 > b.y` (each side reads one table), runs as an embedded
  program in the leaf's aggregation program. On a NULL-extended row,
  `evalEmbeddedForNullRow` returned `EMB_NULL_ROW_UNSUPPORTED` for
  ADD/SUB/MUL_REG_REG, and `ProcessRec` took the THEN path, so the row was
  counted even when the WHERE was false. The evaluator now computes them as
  DBTUP's handlers do: `compareTypedRegs` and `applyTypedArith` moved from
  `Dbtup::InterpreterContext` to the new `dbtup/TypedRegisterOps.hpp`,
  shared by both (the evaluator's copy `nullRowCompareRegs` is gone). Test:
  `ronsql_left_join_cross_arith` (+ `ronsql_jit` mirror) ar-0..ar-7: ADD,
  MUL, SUB, a nullable operand, OR, unsigned, no GROUP BY, an index-scan
  LEFT child.
  - Still `EMB_NULL_ROW_UNSUPPORTED` (THEN path): READ_*_MEM_TO_REG, which
    no API emits in an embedded program, and BRANCH_MEM_OP_ARG without
    `meta_tup`.
- **`is_null_rejecting` and OR: fixed** by C-2 (`6c52f4ee9b0`, RonSQL
  executor review, `../ronsql_executor/README.md`). `is_null_rejecting` now
  takes the LEFT-joined table and counts only its columns as NULL, so
  `c LEFT JOIN o ... WHERE o.amt > 5 OR c.fl = 30` is no longer promoted. A
  WHERE conjunct that stays on a LEFT-joined op is refused ("WHERE on a LEFT
  JOIN's right side that holds for NULL is not supported") until post-join
  filtering exists. Test: `ronsql_left_join_where` lj-5, lj-6, lj-r5..r7.
- **CASE MIN/MAX whose arms are all strings fails to print: fixed.** RonSQL
  refuses mixed arms (bug 1). All-string arms passed, but
  `ResultPrinter::aggregate_arg_charset` only followed a direct column Load,
  so printing and ORDER BY on the aggregate failed with "Could not find
  charset for string aggregation result". It now takes the charset of the
  THEN arm's column, or the ELSE arm's, which `RepeatAgg` requires to be one
  collation. CHAR arms of different sizes then stopped a debug RDRS:
  `NdbSqlUtil::cmpChar` asserts that both CHAR values have one length, and
  the merge compared a CHAR(4) and a CHAR(6) partial result. String MIN/MAX
  results now compare with `NdbSqlUtil::getStringResultCmp`, which for CHAR
  is `cmpCharAnyLength` (cmpChar without the length check; strnncollsp
  pads, NO_PAD strips trailing spaces): `AggInterpreterBase::minMaxString`,
  `JoinAggInterpreter`'s string slot merge, `NdbAggregator::compareStringSlots`
  and `ResultPrinter`'s ORDER BY. Test: `ronsql_case_minmax_string`
  (+ `ronsql_jit` mirror) cm-1..cm-6: VARCHAR(10)/VARCHAR(20) and
  CHAR(4)/CHAR(6) arms, no GROUP BY, ORDER BY the MIN, join aggregation,
  ORDER BY the MAX of the CHAR arms. A CTE output over a CASE aggregate is
  still refused ("CTE aggregate over complex expression").
  - Fixed in `32374dc4f82`: `NdbAggregator::Finalize` counted a string
    MIN/MAX over a CASE at its first arm only. That was an overflow, not
    only an under-estimate: the API copied a record with a wider later arm
    past its fixed 16 KB receive buffer. Finalize now counts the widest
    arm, and since `66f0cea92cd` the receive buffers grow (§4.2).
- **The data node guard against bug 1c: fixed** (`3e71092b7d6`). A program
  that mixes a string MIN/MAX and a number on one slot was refused by
  `NdbAggregator::RepeatAgg` and by mysqld, but not by the data node, and
  the numeric aggregate overwrote the string pointer in the slot.
  `PushdownInterpreter::checkAggSlotKinds`, last in `checkProgram`, walks
  the program's jumps with the possible kind of each register (string,
  other, not loaded) and refuses a slot that gets both (20002 / 1868). It
  reads the skips of an embedded program with `embeddedSkips`, which
  replaced the optimizer's `addEmbeddedJoinPoints`: it follows
  LOAD_CONST16 values to the output-0 write also through a branch that
  lands on it (RonSQL's guarded COUNT(*)), so the bug 1 optimizer may now
  type more opcodes after such programs. Tests: P38, P39,
  `testVarcharMinMax`.
  - Fixed on 2026-11-26 (`10fa2b555cd`, §3.8): SUM or arithmetic on a
    string register; a `kOpLoadCol` whose declared type is not the
    column's; `kOpMov` of a string did not copy its string data. The API
    and RonSQL refuse string arithmetic too (`3e163568ac7`,
    `25c152abe89`).

### 4.2 Kernel
- **An aggregate can read a register the row never loaded (K-1 in
  `../ronsql_executor/README.md`): fixed (K-1b).** Bug 14's
  `checkProgram` covers the rest of K-1, but not this. The skip after an embedded program is
  computed per row, so no check before the program runs can see it. Sum,
  Max, Min, Count and the typed variants only
  `assert(a.type != NDB_TYPE_UNDEFINED)`. Registers are zeroed once in
  Init, so in a release build the aggregate reads an UNDEFINED register or
  the previous row's value. RonSQL reached it through D-1 (fixed in
  `b0371bb91ef`). Before that fix, `ronsql_subquery_filter_decimal`
  aborted both data nodes in a debug build.
  - Fix: `AggInterpreterBase::m_loaded_regs`, a per-row bitmask of
    loaded registers cleared at row start. A load, a constant or
    kOpSetRegNull sets its register's bit; kOpMov and the arithmetic ops
    need their inputs set and set their result's. An aggregate, kOpMov or
    arithmetic op on a register not in the mask fails the row with 1868;
    READ_AGG_REG_TO_REG fails with 878 in DBTUP
    (`InterpreterContext::aggRegistersLoaded`) and in
    `evalEmbeddedForNullRow`. The JIT zeroes its registers per row and
    would have aggregated 0, so `ndb_jit_bridge.c` tracks the registers
    loaded on every path (AND-merged where CASE jumps land) and refuses a
    program that may read another (`JIT_BRIDGE_REG_NOT_LOADED`); it runs
    on the interpreter. Tests: testSpjMalformed P32 (also with the JIT,
    `test_spj_malformed_p32_jit`), bridge_tests T85a-e.
  - Fixed (K-1a): `peekProgramHeader` checked the magic word, `prog_len`,
    the reserved flag bits and the 1024-word limit with `assert` only, so
    a raw NDB API client could abort a debug data node with a bad header
    word. `AggInterpreterBase::checkProgramHeader` now refuses them, in
    `checkProgram` (JOIN_AGG_SETUP_REF 20002) and in `peekProgramHeader`,
    which fails Init and sets `program_rejected()` so the callers report a
    rejected program, not a lack of query memory. Tests: testSpjMalformed
    P30 / P31.
- **Bug 13 leftovers:**
  - `ndbrequire(regTcPtr->opExec)` in `execSCAN_FRAGREQ`: fixed in
    `01e72fb8dbb` (SCAN_FRAGREF 1868, testSpjMalformed P33). DBTC and DBSPJ
    never send the combination, and a release 26.10 node takes SCAN_FRAGREQ
    only from data nodes, so only a debug node was reachable. 26.02 and
    26.05 have no signal scopes: there any API node can reach it, and
    other `ndbrequire`s of that handler too.
  - The primary-key read path (`handleAggReadRow`) has no MTR test for 4046,
    because RonSQL retries temporary errors. A block or NDB API test is needed.
  - The next-range path needs no change: the interpreter exists by then.
- **Bug 16 leftover: fixed** in `e238f66561f`. An inline-type compare
  with charset 0 on a string type reached `cmpChar` with a null collation
  (reachable through the NDB API); a non-string type with a charset failed
  `cmpBinary`'s assert. `NdbSqlUtil::get_compare_collation` checks it at
  all five decode points, and `validateEmbeddedProgram` refuses such an
  embedded program at SETUP. Tests: testSpjMalformed P36 / P37,
  testCteNdbApiFilter Test 33. Fixed on 2026-11-25:
  - `56ca313347a`: GROUP BY metadata whose collation does not fit its
    type (a string with charset 0, which reached the ORDER BY top-N
    compare with a null collation; a non-string with a charset) is
    refused by `AggInterpreterBase::initGBColType`: at SETUP with 20002,
    from a marker or column metadata with 1869. GROUP BY keys compare
    with `getStringResultCmp` (CHAR padded). Tests: P43, P44.
  - `a0aa4bfc8c4`: the five compare sites clamp the length to what was
    staged and check the values with `NdbSqlUtil::check_compare_values`
    (error 40); CHAR values of different lengths compare padded. RonSQL
    itself sends CHAR(8) vs CHAR(12), which stopped a debug node, and
    `cmpVarchar`'s `require` stopped a release node too. Tests: P45,
    testCteNdbApiFilter Tests 34 / 35, NdbSqlUtil-t.
  - Fixed on 2026-11-26 (§3.8): the GROUP BY key compare sites
    (`findInBucket`, `singleRowCteProbe`, `compareGroupsByOrderSpec`)
    trusted a VARCHAR length prefix, and `hashKeyFull` and DBSPJ
    `cte_lookup_hash_key` ignored `get_var_length`'s result
    (`e226cead16a`); upstream `handleBranchAttrOp` had the same `require`
    on API constants (`db7f5dce700`).
- **Single-table pushed aggregation results: not a gap.** DBTUP has sent
  a record over one message fragmented since RONDB-874, and the API
  reassembles it. The real limit was the API's fixed 16 KB receive buffer,
  guarded by `NdbAggregator::Finalize`'s estimate, which counted a string
  MIN/MAX over a CASE at its first arm only: fixed in `32374dc4f82`
  (counted at its widest arm). `66f0cea92cd` then replaced the fixed
  buffer: receive buffers start at a typical record size from Finalize
  and grow on demand; Finalize's limit is the record format's, 65535 bytes
  each for the GROUP BY key and the values; and DBTUP fails a group whose
  key and slots do not fit one 32 KB query memory chunk with the
  permanent error 1873 (`ZAGG_GROUP_TOO_LARGE`) instead of the temporary
  1870.
- **`evictOneGroup` popped the group before it checked the size: fixed
  on 2026-11-27.** A group too long for a result record (a key or values
  over 65535 bytes, which only string MIN / MAX payloads can reach) left
  its chunk's list although it stayed in the table. The query fails then
  either way; the group now leaves the list only once it fits.
- **Mixed versions.** An API from before `9346d8ecc48` that gets fragmented
  join-aggregation records from an upgraded data node uses the old receive
  path, which mixes interleaved fragments. There is no version gate (alpha
  precedent); mention it in the release notes.
- **Missing test hooks:**
  - a second eviction in the scalar CTE_SCAN feed (bug 10's loop). Error
    insert 5126 caps a target at 3 groups, so one eviction always makes room.
    A new insert must refuse the first allocation after an eviction;
  - error inserts that make the bug 3 (allocation failure on the retry) and
    bug 7 (COMPLETE merge failure) tests deterministic.

### 4.3 JIT
- **JIT and interpreter differed on an embedded program that exits
  without writing output 0** (found by `823e7cdd38d`): fixed in
  `917434677ee`. The bridge refuses such a program
  (`JIT_BRIDGE_EMBEDDED_NO_OUTPUT`), so it runs on the interpreter. The
  fold of `BRANCH_REG_EQ_NULL` stays, but only for a register every path
  wrote (`d950f587d15`); a branch onto an output block's WRITE is refused
  (`0860e7af007`).

Optional, performance only:
- Fuse compare-then-jump pairs in scan filters into one inverted compare
  (EQ↔NE, LT↔GE, LE↔GT). This halves the op count of the AND/OR trellis that
  `NdbScanFilter` emits. NULL handling must match the interpreter for each
  condition.
- The program cache does not remember refusals (`jit_progcache.c:285`), so a
  refused filter is retranslated and counted on every scan. Caching refusals
  would change every fallback pin in the `_jit` suites.

### 4.4 Open after 2026-11-30

- **Star and snowflake aggregation, TPC-H Q9:** planned in
  `star_schema_chain_plan.md` (replaces F-fanout in `cte_fix_plan.md`).
  Phase 1a is committed (2026-11-27) and `ronsql_cte_dd_star_agg` ×5 is
  recorded (`23fbf1853b1`): for an aggregating join,
  `QueryPlanner::chainForAggregation` chains the INNER PK / unique-key
  lookups in FROM order so the last table has them as tree ancestors;
  Q9's skip in `ronsqltpch/handler_test.go` is cleared. DBSPJ's
  execution of stars does not change (plan §4.1). On hold by the
  maintainer's decision (no further change to the handling of star
  schemas for now): Phase 1b (probes for index scans off the
  last table's path, guard G1) and Phases 2-5.
- **Fanout tables in pushed joins** (RONDB-1074 Phase 5, extended to the
  NDB API and RonSQL): `storage/ndb/docs/partition_hash_fanout_join_plan.md`,
  approved 2026-11-28 with decisions D1-D4. F0 is committed
  (`a30d4c37cfe`) and its N1 is fixed (`415e660f4b5`, §3.9). F1 (DBSPJ,
  a constant base key covers the z fragments of the base hash) is
  committed and tested (plan §9, `testSpjMalformed` P-62 for its
  refusals). F2 (a prune pattern with the interval flag: each parent
  row's range goes to the fragments of its interval) is committed and
  tested (P-62d for its per-row path). F3 (the NDB API: a pushed root
  scan on the base key is pruned to its interval, and child scans send
  the prune pattern with the interval flag, gated at 26.10.2) is
  committed and tested (`ndb.ndb_partition_hash_fanout_spj`), with
  the DBSPJ fault matrix, a node failure and a rolling upgrade on
  interval scans (plan §9). F4 (pushed join aggregation over intervals)
  needed no code change and is tested
  (`ndb.ndb_partition_hash_fanout_spj_agg`). F5 (RonSQL: an EXPLAIN
  `Pruning:` line on scans of fanout tables, and D4, the base-key index
  for child scans) is committed and tested (`body_fanout_join.inc`
  fj-14 to fj-16 and the pins); next: F7, the benchmark.
- **CTE body scans, left by `57d5ae5a34f`:** an online reorganization
  of the main query's table that commits between DBTC's and DBSPJ's
  reads of its partition count makes the shares overlap or leave gaps;
  not handled. A constant partition-key bound on a CTE body's first
  scan is applied on every fragment of the share, not used to prune
  (as before the fix).
- **Untested paths of the 2026-11-26 fixes:**
  - the CTE_LOOKUP probe and CTE ORDER BY paths of `e226cead16a` are
    tested now (`87e22a67135`, `78a8c325332`): testCteNdbApiFilter
    Tests 36-38 (a BINARY parent column
    as a VARCHAR / LONGVARCHAR key whose length prefix runs past it:
    DBLQH 1265 on one data node, DBSPJ 20002 on more; 1265 with LIMIT
    and for a single-row CTE), Test 39 (a NaN DOUBLE / FLOAT GROUP BY
    value in a CTE ORDER BY / LIMIT: 1869) and testCteProtocol CK-1 (a
    raw CTE_LOOKUP_REQ key entry past the key: 1265). Still untested,
    since only a raw SPJ request with a CTE reaches them: DBSPJ refusing
    a key entry past the key, and a VARCHAR prefix past its value in the
    ORDER BY top-N. Tests 36-38 rely on `lookupCte` not comparing the
    key with the CTE's GROUP BY type;
  - the single-table paths of `b306c658e03` (a GROUP BY or kOpLoadCol
    column id past the table, a pseudo column) and `9d013e4d714` (a TEXT
    or BLOB GROUP BY column) are tested now (`ec7d6569aa1`): P61
    changes one column id
    of a finished NdbAggregator program for `test.p61_agg` and expects
    879 or 1869. The JIT arm of P61 (c) and (d) is not tested;
  - `2ce87f392be` and the reused-connection case (c) of `81e0f764713`
    are tested now (`25a0544e76b`, `3790251ea75`): testJoinAggNdbApi
    Test 27
    (`ndb_push_agg.testJoinAggNdbApiCrossedClose`, error insert 8323) and
    Test 28 (`ndb_push_agg.testJoinAggNdbApiCloseNodeFail`, DBUG keyword
    `ndb_query_close_nodefail_at_end`), both debug only. Case (c) is
    reachable only through a buddy transaction from `Ndb::hupp()`: the
    4008 aborts the query's own transaction. Test 28's wait for
    outstanding batches is checked, not forced (up to 5 tries). The
    force-release of (c) stays: `ndb.ndb_scan_protocol_timeout` passed
    with it on 2026-11-27, every "Leaks" line 0 (its SPJ "due to load"
    cases now release the scan connection after the close, and the next
    scans seize a new one).
- **NdbAggregator follows no CASE arms (won't fix, 2026-11-27):** a
  program in which a string reaches arithmetic on one path only passes
  the builder, and the data node refuses it when the scan runs
  (`checkAggSlotKinds`: 1868, or JOIN_AGG_SETUP_REF 20002). No
  NdbAggregator user (RonSQL, ha_ndbcluster's pushed aggregation) writes
  such a program, and following the arms in the builder would need the
  kernel's walk of the embedded programs' skips (`embeddedSkips`), either
  shared with the NDB API or copied. The maintainer chose to leave it;
  `NdbAggregator.hpp` documents the limit at `Add`.
- **GROUP BY of a CTE output of undefined type (closed, 2026-11-27):**
  `publishGBTypes` (`9d013e4d714`) refuses a GROUP BY type without a
  compare function, but no RonSQL query has one. Every join-aggregation
  state, main or CTE, gets its GROUP BY types from the setup metadata
  before any row (DblqhProxy, `initGBTypesFromMetadata`), typed from the
  program's GROUP BY columns: for a CTE output the virtual column, which
  `build_cte_virtual_tables` always types (source type, COUNT, or a fixed
  widening), and NdbAggregator refuses TEXT and BLOB. The CTE markers of
  the rows do not type the GROUP BY then. Type 0 remains only for an NDB
  API column set to `Undefined` on purpose (JOIN_AGG_SETUP_REF 20002),
  and for a CTE state without setup metadata (raw requests): a node that
  got its groups only by redistribution has no GROUP BY types, and
  `buildCteLinkedBuffer` writes type 0 for its GROUP BY columns.
- **Tables created through the NDB API in tests: fixed** (`a7ed6e15f1c`,
  `2d2348f99c0`). testSpjMalformed
  created `TEST_DB.T1`, and P46 / P49 an ordered index on it, through the
  NDB API. `spj_malformed_case.inc` now creates `test.t1` through mysqld,
  the program looks it up, and P46 / P49 scan its PRIMARY ordered index;
  `suite/ndb_spj/my.cnf` no longer needs `ndb_metadata_check = false`.
- **Watch items:**
  - `ndb_quota.ndb_basic` and warning 4721 (`5a833c08c77`): the race
    needs an initial cluster start just before the test, so a clean
    `--repeat` run is weak evidence. If the warning comes back, check the
    order of three lines in the mysqld log: the binlog thread's
    "Signalling the index stat thread to restart", the stats thread's
    "Initial restart detected", and the startup wait's
    "[wait_setup_completed] Done!". With the fix, "Done!" comes after
    "Initial restart detected";
  - a block test that reads raw aggregate results must wait for the rows
    announced in the EndOfData SCAN_TABCONF, not stop at the conf
    (`0bbb9ca0b8b`, `3538c2c0598`); a new collector should copy
    `collectResults` from testJoinAggSpj.

## 5. Rest of the analysis report (not started)

- §1 "Smaller items": NULL string slot encoding in `emitCteLinkedAggSlot`,
  `MaxBigint`/`MinBigint` unsigned flag, `sendJoinAggSetupRef` field
  zeroing, `LLONG_MIN DIV 1`, DIV with DOUBLE operands, the DATE arm in the
  JIT helper, stale comments and logs, and the CONTINUEB pointer packing order.
- §2b/§2c: the missing tests. Those for bugs 1, 2, 13, 14 and 15 now exist;
  the DBLQH signal-layer gaps in §2c are still open.
- §2d/§2e: error inserts that no test sets, stale doc references, and dead code.
- §3: deduplication (~2 500 lines). Start with the DBLQH REF/CONF builders as
  cold noinline senders taking `callerLine` (§3b-1). The same change covers
  hot-path items L3/L6/L7/L8.
- §4: moving error handling off hot paths. These need a release build and
  before/after numbers (§6 of the report).
