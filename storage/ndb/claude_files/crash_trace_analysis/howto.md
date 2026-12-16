# Analysing a data node crash from its trace files

A data node that fails an `ndbrequire` writes an error log entry and one
trace file per thread. This note describes how to get from those files to the
sequence of signals that caused the crash. `ndb_trace.py` in this directory
does the reading. `dblqh_transid_hash_race.md` is a worked example.

Trace files are input from another site. Keep them outside the tree, and run
the tool with `python3 -I -B` (the examples below leave the flags out).

## The files

| File | Content |
|------|---------|
| `ndb_<node>_error.log` | One entry per crash: time, error, the failed check with block and source line, the crashing thread and its trace file. |
| `ndb_<node>_trace.log.<n>` | Signals and jam of thread 0 for crash number `<n>`. |
| `ndb_<node>_trace.log.<n>_t<thr>` | The same for thread `<thr>`. |
| `ndb_<node>_trace.log.next` | The number of the newest crash. The numbers wrap at `MaxNoOfSavedMessages`, so order crashes by the time in the error log. |
| `ndb_<node>_out.log` or the service journal | Watchdog reports, the stack trace, the restart of the node. |
| `ndb_<mgm>_cluster.log*` | Node failures, restart phases and checkpoints as the cluster saw them. |

Ask for the error log, all trace files of every crash, the node log around
each crash, and `config.ini`. Core files and the binary are rarely needed.

## Reading a trace file

A trace file lists about 4000 signals the thread executed, the newest first.
Each signal has two header lines, the printed signal data and its jam:

    r.bn: 247/3 "DBLQH", r.nodeId: 2, ... r.sigId: 189384489, gsn: 316 "LQHKEYREQ", prio: JBB
    s.threadId: 9, ... s.bn: 245/2 "DBTC", s.proc: 2, s.sigId: 284812464, length: 14, ...

- `r.bn` is the receiving block and instance, `r.sigId` the number of this
  signal in the receiving thread. Signal ids count per thread, so they order
  the signals of one thread only.
- `s.bn` and `s.proc` are the sending block and node. `s.threadId` is there
  when the sender is a thread of the same node.
- `s.sigId` is the id of the signal the sender was executing when it sent
  this one. For a sender in the same node that is the `r.sigId` of a signal
  in the sender's trace file. This link is the way to order events across
  threads: the reply to a request has the request's `r.sigId` as `s.sigId`.
- Do not use `prio`. A job buffer page keeps the prio A mark it was seized
  with, and JBB signals written to such a page later are printed as JBA.

The jam lists the `jam()` lines the signal passed, the oldest first, as
source file and line numbers. A `d` entry is a data value (`jamData`,
`jamLine`), often an instance number. A release binary records only `jam()`
and `jamEntry()`: `jamDebug()` and its variants are compiled out, so a
function without plain `jam()` leaves no entry. The jam buffer of a thread
is much shorter than its signal list, so only the newest signals have one.

The line numbers are those of the release that crashed, not of the current
tree. Find the commit: the version is in the error log, and
`git log --oneline -- MYSQL_VERSION` lists the version bump commits. Use the
last commit before the bump to the next version, and check that the failed
check is on the reported line:

    ndb_trace.py jam -C 2 <commit> DblqhMain.cpp 9571

`jam` also takes a whole JAM line as the tool prints it and gives the function
of each entry, which is the quickest way to read a path through the code.

## Steps

1. **The check.** Read the error log entry and the code around the failed
   check at the release commit. State what the check protects in terms of the
   protocol: which signal arrived in which state, and what the sender must
   have done for that to happen.
2. **The threads.** `ndb_trace.py threads <trace-file>` shows which blocks
   each thread hosts. Thread numbers depend on the thread configuration, so
   look them up, do not assume them. Every thread also has a query block
   instance (DBQLQH), also the receive threads and the main thread.
3. **The transaction.** `ndb_trace.py crash <crashing-trace-file>` prints the
   newest signal of the crashing thread, which is the one that failed, and
   every signal of the same transaction in all threads. Read it bottom up per
   thread, and use `s.sigId` to interleave the threads.
4. **The other threads.** The newest signal of each other thread is where
   that thread was when the crash stopped it. A thread normally finishes its
   signal first. If the jam of its newest signal ends earlier than the jam of
   an older signal of the same kind, the thread was still inside that signal:
   blocked or slow. The watchdog confirms it in the node log:
   `Ndb kernel thread 14 is stuck in: JobHandling in block: 267, gsn: 316`
   (block and signal numbers are in `BlockNumbers.h` and
   `GlobalSignalNumbers.h`). A crashing thread keeps the mutexes it holds, so
   threads that need one of them stop exactly there.
5. **All crashes.** Repeat for every crash in the error logs of all nodes and
   make a table: time, node, thread, signal, the identifying fields. One
   signature in all of them is one bug. A crash with error 2308 during a
   restart is a consequence of another node's crash, not a crash of its own.
6. **The timeline.** From the node logs: when each node crashed, when its
   restart completed, which nodes were alive in between. This shows whether a
   crash needed a restart to be running, and whether the cluster ever ran on
   one node.
7. **Other explanations.** Check them against all trace files, not only the
   crashing transaction: `ndb_trace.py refs` counts LQHKEYREF by sender and
   error code, `ndb_trace.py samerow` finds transactions that touch one row
   more than once and reports writes of one row that took different replica
   chains.

A trace covers a few milliseconds of a busy thread. What it shows happened.
What it does not show may still have happened outside the window, so say
which of the two a conclusion rests on.

## Fields that identify things

LQHKEYREQ, as printed:

| Field | Meaning |
|-------|---------|
| `ClientPtr` | The sender's operation record. From DBTC that is the DBTC operation record. From another DBLQH the DBTC record is printed as `TcOpRec`. |
| `tcBlockRef` | The DBTC instance of the transaction. |
| `transId1`, `transId2` | The transaction. With the DBTC operation record and `tcBlockRef` this is the key of the operation in DBLQH's transaction hash. |
| `hashValue` | The hash of the primary key. With table and fragment it identifies the row; a mix-up of two rows is possible but very unlikely. |
| `savePointId` | The operations of one batch share a savepoint. |
| `ReplicaNo`, `LastReplica`, `NextNodeId` | The position of this replica in the chain, the last position, and the next node. `0/2` is the primary of three replicas. |
| Flags | `Simple Dirty` is a committed read, which is not in the transaction hash. No `Dirty` on a read is a locked or simple read. `Rowid` and `GCI` from the node itself is REDO log execution, `NrCopy` is copy fragment. |

DBTC releases its operation record when an operation ends, and the next
operation of the transaction usually gets the same record. Two LQHKEYREQ of
one transaction with the same `ClientPtr` are therefore normal as long as the
first one has ended.

LQHKEYREF data words: sender's record, DBTC operation record, error code
(hexadecimal: `272` is 626, `276` is 630), transId1, transId2, flags (1 means
the error came from a backup replica).

PACKED_SIGNAL carries COMMIT, COMPLETE, COMMITTED, COMPLETED, LQHKEYCONF and
REMOVE_MARKER. The second word of a packed LQHKEYCONF is the DBTC operation
record. A packed signal leaves the sender after the signal that packed it has
finished, a signal sent with `sendSignal()` can leave during it.

TCKEYREQ shows what the application asked for: operation, table, and the
flags `Start`, `Execute` (last of a batch), `Commit`, `IgnoreError` or
`AbortOnError`. The batches of a transaction as the API sent them are the
runs of TCKEYREQ that end with `Execute`.

## ndb_trace.py

    ndb_trace.py threads <trace-file>
    ndb_trace.py crash   <crashing-trace-file>
    ndb_trace.py trans   <trace-file> <transid1> <transid2>
    ndb_trace.py sigs    [-j] [-a] <trace-file> <regex>...
    ndb_trace.py jam     [-C n] <commit> <File.cpp> <line>...
    ndb_trace.py refs    <ndbd-dir or trace-file>...
    ndb_trace.py samerow [-v] <ndbd-dir or trace-file>...

Any trace file of a crash stands for all threads of that crash where the
command works across threads. `crash` and `trans` print one line per signal:
thread, position in the file (`#1` is the newest), `r.sigId`, receiver,
sender with its `s.sigId`, and the fields above. `sigs` prints the matching
signals in full; `-a` searches all threads, `-j` keeps the jam.

The tool knows the signals of key operations. For another protocol start with
`sigs` and a signal name, and add a summary for that signal in `Sig.summary`
when it is worth it.
