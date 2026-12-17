# CLAUDE.md — NDB Storage Engine

## Claude Context Files

Detailed documentation is organized by topic in `claude_files/`. Read the relevant files when working on a specific area.

| Topic | Directory | Description |
|-------|-----------|-------------|
| SET Config Param | `claude_files/set_config_param/` | Adding runtime-settable config parameters via the MGM client SET command |
| Data Node Security | `claude_files/data_node_security/` | Hardening data nodes against malicious NDB protocol messages |
| TTL / Error 899 rowid | `claude_files/ttl_899_rowid/` | TTL "leftover rowid" investigation: purge is replica-safe, but rowid-less ZINSERT_TTL/ZWRITE forwarding silently amplifies replica divergence into permanent 899; test plan + hardening proposal |
| Compiled Interpreter | `claude_files/compiled_interpreter/` | RONDB-1056 copy-and-patch JIT for pushed-down interpreted programs (aggregation + scan filters); start at `STATUS_AND_NEXT_STEPS.md` |
| TTL on Ring Buffer Tables | `claude_files/ttl_ring_buffer/` | Design (`design.md`), user view (`user_view.md`) and test coverage map (`test_plan.md`) of TTL + MAX_ROWS_PER_PK tables: meta row never expires (DBTUP), purge deletes pass the ring guard, deleteOldest rejected (4358), TTL is a creation-time property, version gate |
| QMGR Join Protocol | `claude_files/qmgr_join_protocol/` | Slides (`qmgr_join_protocol.html`, open in a browser) on how a data node gets its node id from ndb_mgmd before it may join, how the QMGR president includes it, signal by signal, the CM_ADD(Abort) of an inclusion that a missing transporter link stalls, and how a node that has not joined may fail without failing the others. `testing.md`: the tests to run and how to set up the firewall for the firewall tests |
| Crash trace analysis | `claude_files/crash_trace_analysis/` | Read this first when asked to analyse a data node crash (error log, `ndb_<node>_trace.log.<n>_t<thr>` files, node log). The method from the failed ndbrequire to the signal sequence that caused it, and `ndb_trace.py`, which reads the trace files |
| Replica chain switch | `claude_files/replica_chain_switch/` | `design.md`: the problem (InplaceCharPkChange 630, possible replica divergence when two writes of one row in one transaction take different replica chains during a node restart) and the first approach (keep the chain at COMMIT_STORED, chain clock, rebalance in start phase 120), reverted 2026-11-26 and kept as history. `same_row_serialization.md`: the current design, implemented 2026-11-26, first autotest run 2026-11-26: DBTC holds back a write or locked read while an earlier write or locked read of the same row in the same transaction is in flight along another path (two reads never wait; a read and a write only when the read has the higher savepoint, as a read of a batch sees the row as before the batch in any order), MaxParallelOperationsPerTransaction limits the operations in flight, error inserts 8321/8322, counters SAME_ROW_WAITS/PARALLEL_OP_WAITS, the reverted and kept commits, tests. Backported to 26.02 on 2026-12-16: the last section of `same_row_serialization.md`, On 26.02-main, says what was taken and what differs |
| DBSPJ analysis | `claude_files/dbspj/` | RONDB-1124: HTML documents (open in a browser) on the attribute-information protocol into DBSPJ, the DBSPJ state machine with DBTC/DBLQH, and query execution including DBTC join aggregation; the weaknesses found and the tests that target them. Start at `README.md` |

### set_config_param

- `architecture.md` — Signal flow from MGM client through to data node, design notes
- `howto_add_new_param.md` — Step-by-step guide (only 2 files need changes)
- `reference.md` — File locations, what doesn't need changes, verification checklist

### data_node_security

- `tiered_response_policy.md` — Two-tier response policy, full design (v2, FINAL)
- `audit_implementation_guide.md` — Step-by-step for adding new violation sites; API reference and pre-commit checklist
- `monitoring.md` — Prometheus scrape config, Loki/Splunk filters, alerting recommendations
- `fragmented_signal_security.md` — Phase 1 hardening (done) + Phase 2 protocol extension (planned)
- `tckeyreq_security.md` — Historical plan for TCKEYREQ/KEYINFO/ATTRINFO hardening (implemented)
### ttl_899_rowid

- `findings.md` — Full audit findings (mechanism verdicts M1-M6, restart scenarios S1-S6, end-to-end 899 interleaving, seed analysis with fixed-bug history, observability, test designs, hardening fix, continuation checklist)
- `repro_test.md` — Natural-window verdict (NR-copy window closed, 3 traces agree) + ttl_nr_copy_window regression test + timing-only ERROR_INSERT 5113
- `probe_tests.md` — Replica-consistency invariant include, 899 detector control test (SQL 1205 + Warning 1297 signature), copy×churn probe results
- `impact_analysis.md` — Always-carry-rowid principle blast radius, per-subsystem impact, failure policy, rollout plan; fully-replicated findings (deferred)
- `normal_insert_analysis.md` — Proof a normal INSERT cannot create the fork; abort-ordering closure; benign transient-899 windows on healthy clusters
- `fix_design.md` — Design of the replica-rowid forwarding + verification fix (error 1245, EI 5118, version gate): decision log, REDO safety proof, NR-copy interplay, mixed-version behavior
- `validation_report.md` — Fix build+test validation (33/33 green, both gate states, zero 1245 false positives); version-gate dormancy caveat; ERROR_codes merge rule

### crash_trace_analysis

- `howto.md` — The files of a crash, how to read signals and jam (signal ids order one thread only, `s.sigId` links threads, a release binary records only plain `jam()`), the steps from the failed check to a table of all crashes, the fields that identify operations and rows
- `ndb_trace.py` — The tool. Run it as `python3 -I -B ndb_trace.py <command>` and keep the trace files outside the tree. `threads` (blocks per thread), `crash` (the crashing signal and its transaction in all threads), `trans`, `sigs`, `jam` (jam lines to source and function at the release commit), `refs` (LQHKEYREF by sender and error), `samerow` (rows a transaction touches more than once, and writes of a row on different replica chains)
- `dblqh_transid_hash_race.md` — Worked example and known signature: ndbrequire on `checkTransaction()` in `execLQHKEYREQ` (line 9571 in 26.02.14). A query thread sent LQHKEYREF for an aborted locked read before the operation left the LDM's transaction hash. The fix, the `UseQueryThreadLockedReads=false` workaround, which threads share a transaction hash (`m_curr_lqh`) and why the other reply paths and scans are safe, the `check_tabstate()` and `getHashIndex()` fixes found in the same audit, and how the replica inconsistency explanation was ruled out for the crashes
