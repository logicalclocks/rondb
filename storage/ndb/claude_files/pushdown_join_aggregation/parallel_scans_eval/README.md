# PARALLEL_SCANS evaluation: runs E0 to E5

RONDB-1124. These runs decide whether the number the data nodes take from
their CPU usage is a good default for `PARALLEL_SCANS`, and what to change
in the function if it is not (`Thrman::calculate_parallel_scans`). They
are step 4 of the plan; E0 is the check by hand that step 3 still owes.

Status 2026-12-05: the runs are going on. The results below are the
first E0 runs, recorded as they came in; E1 to E5 have no recorded
result yet.

None of these runs depends on step 6 of the plan: Q3 has no CTE, and Q17
joins its CTE by key, so neither scans a CTE.

## Setup

- The test cluster of the earlier runs: 2 data nodes, TPC-H at scale
  factor 0.2, the indexes of `.bench_tpch indexes`, 4 fragments per
  table.
- The CPUs of a data node are what the level line prints (below). On
  2026-12-05 that is 18: `NumCPUs=4` was taken out of the cluster's
  configuration, so the data nodes count the machine's CPUs. The runs
  before that date had 4, and their times do not compare with these.
- Data nodes, NDB API and RDRS built from the same commit, cluster and
  RDRS restarted after the build.
- Nothing else running against the cluster, except in E5.
- Every run is RonSQL only (the last argument `ronsql`), so that the
  MySQL server's pushed joins do not add load to the data nodes.

The statement files are in this directory. In the commands, `E` stands
for its path:

```
/Users/mikael/mysql_trees/ronsql_fix1/storage/ndb/claude_files/pushdown_join_aggregation/parallel_scans_eval
```

| File | Statement |
|---|---|
| `q3.sql`, `q17.sql` | No hint: the data nodes' number |
| `q3_ps1.sql` … `q3_ps16.sql` | Q3 with `PARALLEL_SCANS` = 1, 2, 4, 8, 16 |
| `q17_ps1.sql` … `q17_ps16.sql` | Q17 (rewritten form) with the same numbers |
| `q3_fpw2_ps8.sql`, `q3_fpw4_ps8.sql` | Q3 with `FRAGS_PER_WORKER` = 2 and 4 and `PARALLEL_SCANS = 8` |

Q3 is the statement that gains from many scans at once (with 4 CPUs:
41 ms at 16 against 58 ms at 4). Q17 is the CPU-heavy one that gains up
to 4 and not beyond.

With 4 fragments per table a statement cannot run more than 16 fragment
scans at once (4 requests, each 4 fragments of a joined table), so every
number from 16 up behaves the same.

### Reading the level

From the source tree, in a second terminal:

```
prod_build/bin/ndb_mgm -c localhost:13000 -e "all dump 104006"
grep "PARALLEL_SCANS:" prod_build/mysql-test/var/mysql_cluster.1/ndbd.*/ndbd.log | tail -2
```

Each data node prints one line: the CPU usage of its block threads over
the last 100 ms, the level (0 to 3), its CPUs and the fragment scans per
query for that node. That is two per CPU at level 0, then a half, a
quarter and an eighth; a statement gets it times the two data nodes.

| CPUs per node | Level 0 | Level 1 | Level 2 | Level 3 |
|---|---|---|---|---|
| 18 (now) | 36, statement 72 | 18, statement 36 | 9, statement 18 | 4, statement 8 |
| 4 (before) | 8, statement 16 | 4, statement 8 | 2, statement 4 | 1, statement 2 |

- `all dump 104006 <0..3>` forces a level.
- `all dump 104006 255` goes back to the CPU usage. Do this after every
  run that forced a level.

A reading is one moment of 100 ms. Where a run below says **[level]**,
take three readings while it runs.

### Seeing every change of the level

A reading can miss what happens between two of them. From the build of
2026-12-05 the data nodes can print each change:

```
prod_build/bin/ndb_mgm -c localhost:13000 -e "all dump 104007 1"
```

Each node then writes a line for every change, with the CPU usage that
caused it:

```
PARALLEL_SCANS: level 0 -> 1, CPU usage of the block threads 52%, 4 fragment scans per query for this node
```

`all dump 104007 0` stops it. The level can change every 100 ms, so
turn it off after the runs. For a **[level]** run, turn it on before the
run and paste the lines the run added; no lines means the level did not
move.

### What to paste

For every command: the line of the run with the average and p95 latency
(and the requests per second, if the run prints it). For a **[level]**
run also the three pairs of `PARALLEL_SCANS:` lines.

## E0: the number follows the level (step 3 check)

1. Idle cluster: read the level. Expected: level 0, and two fragment
   scans per CPU for each node.
2. Force each level and run Q3 without a hint:

   ```
   all dump 104006 1      then   .bench_tpch @E/q3.sql 1 30 ronsql
   all dump 104006 2      then   .bench_tpch @E/q3.sql 1 30 ronsql
   all dump 104006 3      then   .bench_tpch @E/q3.sql 1 30 ronsql
   all dump 104006 255
   ```

3. For comparison, the fixed numbers the levels give (the table above).
   With 18 CPUs: `.bench_tpch @E/q3_ps16.sql 1 30 ronsql` for levels 1
   and 2 (36 and 18, which behave as 16), and `q3_ps8.sql` for level 3.

Passes when each level gives the time of its fixed number.

Result on 2026-12-05, 18 CPUs per node, 1 thread and 30 requests each.
**Passed**: level 3 and the fixed number 8 are the same run.

| Run | Statement's number | Requests | Share | Average | p95 | Fragment scans started |
|---|---|---|---|---|---|---|
| Level 1 | 36 | 4 | 9 (all 4 fragments) | 19.91 ms | 20.54 ms | 407 |
| Level 2 | 18 | 4 | 4 (all 4 fragments) | 20.16 ms | 21.93 ms | 407 |
| Level 3 | 8 | 4 | 2 | 29.10 ms | 29.65 ms | 238 |
| `q3_ps8.sql` | 8 | 4 | 2 | 29.09 ms | 29.84 ms | 238 |
| `q3_ps4.sql` | 4 | 4 | 1 | 34.49 ms | 35.82 ms | 154 |
| `q3_ps2.sql` | 2 | 2 | 1 | 55.71 ms | 56.36 ms | 153 |

- The node log shows the numbers 18, 9 and 4 per node for the three
  levels.
- Levels 1 and 2 are the same run for Q3, as expected with 4 fragments
  per table. `q3_ps16.sql` was not run; it should give their time.
- The requests are those the model gives: 4 down to the number 4, then 2.

Result on 2026-12-05 with `NumCPUs=4` put back, 1 thread and 30 requests
each. **Passed**: every forced level is the run of its fixed number.

| Run | Statement's number | Requests | Share | Average | p95 | Fragment scans started |
|---|---|---|---|---|---|---|
| No level forced | from the CPU usage | 4 | see below | 46.95 ms | 48.74 ms | 244.6 |
| Level 1 | 8 | 4 | 2 | 47.15 ms | 48.02 ms | 239 |
| `q3_ps8.sql` | 8 | 4 | 2 | 48.60 ms | 50.08 ms | 239 |
| Level 2 | 4 | 4 | 1 | 57.46 ms | 60.58 ms | 154 |
| `q3_ps4.sql` | 4 | 4 | 1 | 57.82 ms | 62.33 ms | 154 |
| Level 3 | 2 | 2 | 1 | 81.12 ms | 82.47 ms | 153 |
| `q3_ps2.sql` | 2 | 2 | 1 | 80.68 ms | 82.26 ms | 153 |

**The run without a forced level ran with a share of 2, not 4, and why
is open.** Its 244.6 scans per statement are one statement with 407 (a
share of 4) and 29 with 239 (a share of 2): (407 + 29 x 239) / 30 =
244.6, and its time is that of level 1. I first took this as one client
keeping the node above 45 % busy and halving its own number. The E1 runs
that followed did not show it: no effect of the level was seen (reported
on 2026-12-05, output not pasted). So either something else was using
CPU during that first run, which came right after the cluster was
started with `NumCPUs=4`, or the level moves in a way the runs did not
show. The change lines of `DUMP 104007 1` during E1 settle which.

The scans started are the same with 4 and with 18 CPUs for the same
share (239 and 238, 154, 153): they depend on the share only.

The fragment scans started fall with the share: 407 with 4 fragments at
once, 238 with 2, about 154 with 1, and the same with 2 requests as with
4. A request divides its batch over the fragments it scans at once, so
with 4 at once a batch ends when one fragment has filled its quarter,
and the batches of `orders` carry about a third of the rows they carry
with one fragment at a time (25, 15 and 9 batches per request, from the
counts). More fragments at once is still faster, but it pays for it in
rounds. Input for the batch size work.

## E1: one client, back to back

The CPU usage includes the statement's own scans. This run shows whether
a client that runs alone lowers its own number. Turn the change lines on
first (`all dump 104007 1`) and paste the lines each run adds, and the
"fragment scans started" figure of each run: for Q3 it is 407 per
statement at the full number and about 239 at half of it.

```
.bench_tpch @E/q3.sql 1 300 ronsql        [level]
.bench_tpch @E/q3_ps16.sql 1 300 ronsql
.bench_tpch @E/q17.sql 1 100 ronsql       [level]
.bench_tpch @E/q17_ps16.sql 1 100 ronsql
```

- Passes when the run without a hint is within 5 % of the run with 16,
  for both statements.
- If it is slower and the readings show a level above 0, the lone client
  throttles itself. The function then has to change before E2 means
  anything: tell me and stop here.

## E2: several clients

Stage A, 12 runs. T is the number of threads, each sending 30 requests:

```
.bench_tpch @E/q3.sql 4 30 ronsql         [level]
.bench_tpch @E/q3_ps4.sql 4 30 ronsql
.bench_tpch @E/q3_ps8.sql 4 30 ronsql
.bench_tpch @E/q3_ps16.sql 4 30 ronsql
.bench_tpch @E/q3.sql 16 30 ronsql        [level]
.bench_tpch @E/q3_ps4.sql 16 30 ronsql
.bench_tpch @E/q3_ps8.sql 16 30 ronsql
.bench_tpch @E/q3_ps16.sql 16 30 ronsql
.bench_tpch @E/q17.sql 4 30 ronsql        [level]
.bench_tpch @E/q17_ps2.sql 4 30 ronsql
.bench_tpch @E/q17_ps4.sql 4 30 ronsql
.bench_tpch @E/q17_ps16.sql 4 30 ronsql
```

The figure compared is the statements per second, T divided by the
average latency, and the p95 latency beside it.

- The default is right when, at each T, its statements per second are
  within 10 % of the best fixed number, and its p95 is no more than 25 %
  above that run's p95.
- With 18 CPUs the default can only be 16 or more (levels 0 to 2) or 8
  (level 3) for these statements. If a number below 8 is the best under
  load, the lowest level is too high for a machine with many CPUs and
  few fragments per table.
- Stage B, only if stage A does not settle it: the same for T = 2 and 8,
  and with `q3_ps1.sql`, `q3_ps2.sql`, `q17_ps1.sql`, `q17_ps8.sql`.

## E3: fewer requests with a larger share

At the same number, 8: four requests that each scan 2 fragments at once,
two that scan 4, one that scans 8.

```
.bench_tpch @E/q3_ps8.sql 1 50 ronsql
.bench_tpch @E/q3_fpw2_ps8.sql 1 50 ronsql
.bench_tpch @E/q3_fpw4_ps8.sql 1 50 ronsql
.bench_tpch @E/q3_ps8.sql 8 30 ronsql
.bench_tpch @E/q3_fpw2_ps8.sql 8 30 ronsql
.bench_tpch @E/q3_fpw4_ps8.sql 8 30 ronsql
```

With one client, more requests were faster in the earlier runs. This
shows whether that still holds with 8 clients, where each request also
costs work in the threads that coordinate the statements. If fewer
requests win under load, DBTC's rule (as many requests as the number
allows) should depend on the level too.

## E4: the function

No runs of its own. From E2 I compare, for each T, the level the default
ran at with the fixed number that was best, and from that judge the three
thresholds (45, 70 and 90 % CPU usage) and the number at low usage (two
per CPU). It needs the **[level]** readings of the E2 runs.

## E5: key reads and writes next to the statements

A second rondb-cli session runs a key-value load through the MySQL
server while the first runs Q3. I have only read the help line of the
load commands, so check the arguments before the first run:

```
.load_sql 4 1000 10                       once
.bench_sql_cont 8 1000 10 0 120           reads only, for 120 seconds
```

Choose the threads of the load so that an idle reading shows the block
threads between 50 and 70 % busy. Then, with the load running each time:

```
(load alone)                                  [level]
.bench_tpch @E/q3.sql 1 100 ronsql            [level]
.bench_tpch @E/q3_ps16.sql 1 100 ronsql
.bench_tpch @E/q3_ps2.sql 1 100 ronsql
```

Paste the latency and throughput of the load for each of the four cases
beside the Q3 lines.

- The default is right when the load's latency with it is clearly closer
  to "load alone" than with 16, and Q3 is not slower than with 2.
- If the load suffers as much as with 16, the thresholds are too high;
  if Q3 is as slow as with 2 while the load is unaffected, they are too
  low.

## Order

E0 and E1 first: they take a few minutes and decide whether the rest can
be run with the function as it is. Then E2 stage A, E3 and E5 in any
order.
