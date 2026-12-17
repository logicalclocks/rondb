# DBLQH: duplicate operation in the transaction hash (worked example)

A crash analysed with the method in `howto.md`. Keep it as an example of the
method and as the description of a known signature.

## Signature

    Error 2341, Internal program error (failed ndbrequire)
    DBLQH (Line: 9571) Check !checkTransaction(localNextTcConnectptr,
                             regTcPtr->tcHashKeyHi, regTcPtr, true) failed

Found in 26.02.14 (line 9571 there). The newest signal of the crashing thread
is an LQHKEYREQ, and the jam ends at the check. The cluster had three data
nodes with three replicas, 8 LDM, 4 TC, 2 receive threads and the main
thread, and the RDMA transporter to the API nodes. Eight crashes in three
hours on all three nodes. Three times a node crashed while another one was
restarting, which left one node running; the cluster never stopped.

## What the check protects

`execLQHKEYREQ` puts every operation that is not dirty into the transaction
hash of the LDM that owns the fragment. The key is the transaction id, the
DBTC operation record and the DBTC block reference. The check fails when an
operation with the same key is already there. DBTC gives one operation record
to one operation at a time, so the earlier operation had ended for DBTC but
not for DBLQH.

## What the traces showed

The same sequence in all eight crashes, on the node that had both the DBTC
instance and the primary replica:

1. TCKEYREQ Read-Ex with `Execute` and `IgnoreError` on a row that does not
   exist. A locked read with the Execute flag may run in a query thread
   (`UseQueryThreadLockedReads`, default true), and DBTC sent it to DBQLQH in
   a receive thread or the main thread.
2. The query thread got 626 from DBACC, aborted the operation and sent
   LQHKEYREF. Its jam ends at the `jam()` before that send in
   `continueAfterLogAbortWriteLab`. An older signal of the same kind in the
   same thread continues with `releaseTcrec` and `handle_release_frag_access`.
   The watchdog reported the thread stuck in block 267, gsn 316.
3. DBTC got the LQHKEYREF, released the operation record and answered the
   API. The API sent the next batch: Insert of the same row and a Write on
   another table, with Commit.
4. DBTC gave the released record to one of them and sent LQHKEYREQ to the LDM
   thread: same transaction, same DBTC operation record. In seven crashes it
   was the Insert of the row the Read-Ex had looked for (same table, fragment
   and hash value), in one the Write on the other table. The LDM thread found
   the read still in the hash.

`s.sigId` gave the order across threads: the LQHKEYREF in the DBTC thread
carried the `r.sigId` of the Read-Ex in the query thread, and the Insert
arrived in the DBTC thread a few signals after it.

## Cause

`continueAfterLogAbortWriteLab` sent LQHKEYREF and then called `cleanUp()`,
which takes the operation out of the hash. With both in one thread the order
does not matter. A query thread is another thread than the LDM thread that
runs the next operation, and `sendSignal()` can hand the signal to DBTC's
thread before it returns: threads from the first receive thread on flush the
signals to a destination when two are waiting (`MAX_SIGNALS_BEFORE_FLUSH_RECEIVER`),
the others at 20. If the query thread is then delayed before it has the hash
mutex, the answer from the API can overtake it. What delayed it is not in the
traces. A wait for one of the four hash mutexes of the LDM
(`NUM_TRANSACTION_HASH_MUTEXES`) is likely, and the short round trip of the
RDMA transporter made the window easy to hit.

## Fix

The operation leaves the transaction hash before the reply is sent:
`deleteTransidHash()` is called in `continueAfterLogAbortWriteLab` before the
LQHKEYREF, ABORTED, LQH_TRANSCONF or ABORTCONF, and
`cleanUpNoDeleteTransidHash()` releases the operation after it. `cleanUp()`
cannot be used for the second part: its `deleteTransidHash()` checks that an
operation that is not in the hash has no duplicate there, and after the reply
the next operation with the same key is a legitimate one.

Workaround without the fix: `UseQueryThreadLockedReads=false`. Locked and
simple reads then run in the LDM thread.

## The other places that reply before they clean up

Which threads use a transaction hash decides this. `m_curr_lqh` selects the
hash, and it is the block itself except inside `execLQHKEYREQ` of an
operation that is not dirty in a query block, where it is the LDM that owns
the fragment. So the hash of a query block is used by its own thread only,
and the hash of an LDM block by its own thread and by query threads that run
locked or simple key reads on its fragments. A reply is a problem when all
three hold: it lets the sender of the request use the key again while the
transaction lives, it can leave before the signal has finished, and another
thread can insert that key into the same hash.

| Place | Reply | Why it is safe |
|-------|-------|----------------|
| `packLqhkeyreqLab`, simple read | LQHKEYCONF | Packed signal: it leaves after the signal that packed it has finished, when the operation is out of the hash. |
| `handleUserUnlockRequest` | LQHKEYCONF | Packed signal. The locking operation is cleaned up before it is even packed. |
| `completeTransLastLab`, `completeTransNotLastLab`, `completeUnusualLab` | COMPLETED, COMPLETE, ABORTED, COMPLETECONF | They end the transaction. The key is not used again under that transaction id. |
| Dirty operations (`commitContinueAfterBlockedLab`, `packLqhkeyreqLab`, TCKEYREF) | any | Never in the hash. |
| `earlyKeyReqAbort` | LQHKEYREF | The operation was never in the hash and is released before the reply. |
| `tupScanCloseConfLab` → `handle_finish_scan` | SCAN_FRAGCONF (closed), SCAN_FRAGREF | See below. |

A scan does reply before it leaves the hash, with `sendSignal()`, and DBTC
does use the key again at once: `execSCAN_FRAGCONF` sends the SCAN_FRAGREQ
of the next fragment with the same scan fragment record and transaction id.
It is safe because a scan is in the hash of the block that executes it, and
only that block's thread inserts scans there. The new SCAN_FRAGREQ goes
either to the same block, where it is executed after the closing signal has
returned, or to another block, which has another hash. A key operation that
a query thread inserts into an LDM's hash does not collide with a scan of
the same key either: `checkTransaction()` matches key operations with key
operations and scans with scans. If scans are ever put into another block's
hash, as locked key reads are, the scan close needs the same change as the
abort.

All of this rests on `m_curr_lqh` being the block itself outside
`execLQHKEYREQ`. `check_tabstate()` broke that in two ways, found by reading
during this audit and fixed with the abort. It called `reset_curr_ldm()`
before a read on a read-only table went on, so a locked read in a query
thread continued with its own block's hash and pool for a record of the LDM.
And it did not call it after aborting on a table state error, so the next
signal of the query thread, a scan for example, used the LDM's hash and
records. The rule: every exit of `execLQHKEYREQ` calls `reset_curr_ldm()`,
and nothing calls it while the operation is still being executed.

The same audit found that `getHashIndex()` took the modulus with the hash
size of the executing block while the bucket was in the hash of `m_curr_lqh`.
A query block's hash has `TRANSID_HASH_SIZE` buckets. An LDM's has more once
it has more operation records than that (40% of its reserved operations,
which follow `MaxNoOfConcurrentOperations` per LDM). In such a configuration
a locked read from a query thread went into another bucket than the one the
LDM thread searches at commit and abort. `getHashIndex()` now uses
`m_curr_lqh->ctransidHashSize`. In the crash above the sizes were equal: the
LDM thread found the query thread's entry in the bucket it computed.

## Tests

The fixes are RONDB-1178. Both tests need a debug build and one data node,
so that DBTC is on the node that runs the read.

- `ndb.ndb_query_thread_read_miss` (SQL): 20 transactions that read a
  missing row with `FOR UPDATE` and then insert it. At low load DBTC sends
  every read to the LDM threads, so error insert 8324 sends the locked read
  to the query block of a third thread, and error insert 5173 makes that
  thread send the LQHKEYREF with JBA and sleep 50 ms before it releases the
  read. Without the fix the insert stops the node.
- `ndb.ndb_query_thread_hash_size` (the `LockedReadQueryThreadHashSize` case
  of `testNdbApi`): one LDM with 340000 local operations, so that its hash
  has at least 136000 buckets against the 131072 of a query block. The case sets
  high bits in its transaction ids, because the buckets differ only for a
  hash key of 131072 or more. An exclusive read in a query block (error
  insert 8318) is rolled back and the row updated. Without the fix the
  update waits for the lock of the read and fails with 266.

## What it was not

The first idea was that replicas had become inconsistent during a node
restart, by two writes of one row in one batch taking different replica
chains. Checked with the traces:

- The first crash happened with all nodes up and no restart before it.
- `ndb_trace.py refs`: every LQHKEYREF in all dumps was 626 without the
  replica flag. A backup that differs from its primary answers with the
  replica flag set: 630 to an insert, 626 to an update or delete.
- `ndb_trace.py samerow`: the application did write one row twice in one
  batch (Insert and Update, same savepoint), about 2300 times in the eight
  dumps, but no pair took different chains.

So the workload was exposed to that problem during the restarts the crashes
caused, and the dumps neither show it nor exclude it outside their windows.
The crashes themselves did not need it.
