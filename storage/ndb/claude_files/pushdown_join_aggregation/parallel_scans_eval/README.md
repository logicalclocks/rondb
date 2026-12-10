# PARALLEL_SCANS evaluation: runs E0 to E5

RONDB-1124. These runs decide whether the number the data nodes take from
their CPU usage is a good default for `PARALLEL_SCANS`, and what to change
in the function if it is not (`Thrman::calculate_parallel_scans`). They
are step 4 of the plan; E0 is the check by hand that step 3 still owes.

Status 2026-12-05: the runs are going on. The results below are the
first E0 runs and the runs with 3 clients (under E2), recorded as they
came in; E1 and E3 to E5 have no recorded result yet. With 3 clients
the default did not pass: it lowered the number where the full number
is the best, and the level flipped between 1 and 2 several times a
second. The function was changed for that on 2026-12-05 (thresholds 65,
78 and 90 %, and a margin of 10 points before the level comes down).
With it the level no longer flips; 3 clients settle at level 2, 10 %
below the full number, and one client alone is still at level 1 on one
of the two nodes. That was accepted the same day and the function
stays. The results up to the decision are from the function before it.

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
4. The batch statistics (`DUMP 2651`, 2026-12-05) show why, and it is
not what was first written here (fewer rows a round with more fragments
at once; that was derived from the counts and was wrong):

- The rounds are the same for every share: 94 rounds of `orders` per
  statement, about 312 rows each. A round ends on the bytes of the
  batch: the API sends 12 bytes a row for a joined table and a row of
  `orders` on its way to DBSPJ is 36, so 990 rows become about 330.
- What grows with the share is the fragment requests a round needs.
  `lineitem` is partitioned as `orders`, so the keys of a round go only
  to the fragments of `lineitem` that the round's rows of `orders` came
  from: 1.3, 2.1 and 3.9 fragment requests a round with 1, 2 and 4
  fragments at once (118, 202 and 370 per statement). Add the 4 scans
  of `customer` and the 32 of `orders` and it is the 154, 238 and 406.

So more fragments at once does not cost rounds; it costs one fragment
request per fragment and round, for rows that are read either way. The
figures with the batch DBSPJ chooses are in `ronsql_cli_benchmarks.md`.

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

### 3 clients: the level does not settle, and the full number is the best

Run on 2026-12-05 with `NumCPUs=4` and the change lines on
(`all dump 104007 1`), each run 3 threads and 300 statements per thread:
first `q3.sql` four times back to back, then the four fixed numbers.

The level columns are read from the change lines of both node logs. The
boundaries of the four `q3.sql` runs are worked out from the first
change line and the run times, so their percentages are good to about a
point.

Without a hint (the default):

| Run | Statements per second | Average | p95 | Scans started | Time at level 1, node 1 / node 2 | Changes of the level, node 1 / node 2 | Scans the levels predict |
|---|---|---|---|---|---|---|---|
| 1 | 29.07 | 102.99 ms | 112.56 ms | 158.0 | 3.9 % / 3.5 % | 23 / 17 | 157.7 |
| 2 | 26.52 | 112.68 ms | 138.32 ms | 181.4 | 33.1 % / 30.8 % | 133 / 125 | 181.2 |
| 3 | 27.62 | 108.34 ms | 128.42 ms | 184.6 | 36.9 % / 34.4 % | 150 / 138 | 184.7 |
| 4 | 27.64 | 108.12 ms | 129.94 ms | 191.7 | 42.7 % / 41.1 % | 146 / 157 | 190.5 |

The rest of the time is level 2, apart from two single samples at level
3 on each node and level 0 at the start and the end.

With a fixed number. The level columns are what the nodes worked out
from the CPU usage during the run; a statement with a fixed number does
not use it, so they show how busy each number makes the nodes:

| File | Requests | Share | Statements per second | Average | p95 | Scans started | Time at level 1, node 1 / node 2 | Time at level 2 |
|---|---|---|---|---|---|---|---|---|
| `q3_ps2.sql` | 2 | 1 | 24.79 | 121.00 ms | 126.17 ms | 153 | 100 % / 100 % | none |
| `q3_ps4.sql` | 4 | 1 | 26.30 | 113.92 ms | 128.74 ms | 154 | 62 % / 58 % | 38 % / 42 % |
| `q3_ps8.sql` | 4 | 2 | 29.84 | 100.48 ms | 109.44 ms | 239 | 21 % / 11 % | 79 % / 89 % |
| `q3_ps16.sql` | 4 | 4 | 30.79 | 97.34 ms | 110.16 ms | 406 | 4 % / 4 % | 96 % / 96 % |

What the runs show:

- **The mechanism does what it is meant to.** The prediction in the
  first table is the time at each level times the scans a statement
  starts at that level (407, 239, 154 and 153 for levels 0 to 3, from
  E0), averaged over the two nodes. It is within about one scan per
  statement of the measured figure in every run. So each statement
  takes the number of the level at the moment it starts.
- **The full number is the best at 3 clients**: 16 gives the most
  statements per second, 8 is 3 % below it, 4 is 15 % below and 2 is
  19 % below. More fragments at once still pays when three statements
  share the nodes.
- **The default lowers the number where the full one is best.** Three
  of its four runs are 10 to 14 % below `q3_ps16.sql` in statements per
  second, with a p95 17 to 26 % above. By the rule of this section
  (within 10 %, p95 within 25 %) the default does not pass at 3
  clients. It is at level 2 most of the time, which is the number 4.
- **The level feeds itself.** With a share of 1 (`q3_ps4.sql`) the
  nodes are at or below 70 % busy about 60 % of the time; with a share
  of 2 (`q3_ps8.sql`) they are above 70 % for 80 to 90 % of it. So at
  level 2 the default gives a share of 1, the usage drops under the
  threshold and the level goes to 1; there the share is 2, the usage
  goes over it and the level goes back. In runs 2 to 4 the level
  changes 4 to 5 times a second on each node, and a stay at level 1 is
  0.17 s on average.
- **Runs 2 to 4 are that mix.** A mix of the `q3_ps4.sql` and
  `q3_ps8.sql` rates in the proportions of the levels gives 27.3 to
  27.7 statements per second; measured 26.5 to 27.6. Which share a
  statement gets is chance, and p95 is 19 to 23 % above the average
  where the fixed numbers have 4 to 13 %.
- **Run 1 is not explained.** It was at level 2 for 96 % of the time, so
  it is nearly `q3_ps4.sql`, yet it ran 10 % faster than that run. It
  was the first run after an idle cluster. It also means a single run
  can be off by that much; the order 2, 4, 8, 16 is still clear, the 3 %
  between 8 and 16 is not.
- **The CPU usage never reached the top level**: with 16 and 3 clients
  the samples that take the level to 2 are 81 to 84 % on average and
  88 % at most, and none passes 90 %.

Also in the node logs, not pasted: one busy period of 14.5 seconds at
10:19:55 UTC, at level 1 on both nodes from its first sample to its
last. Its length is that of `q3.sql 1 300` at 47 ms a statement. If
that is what ran, it settles the open point of E0: with 4 CPUs one
client alone keeps the nodes between 45 and 70 % busy and runs at half
its number, 47 ms where the full number gives 41 ms. The E1 runs that
showed no effect would then be the ones with 18 CPUs, where levels 1
and 2 still give Q3 every fragment.

What follows for the function (E4):

- The thresholds were too low for this load. Nothing up to 88 % busy
  should lower the number here, and 45 % halved it and 70 % quartered
  it.
- These runs have no case where a lower number wins. The runs with 16
  clients (stage A above) show whether one exists when the nodes are
  full; if not, the only reason left to lower the number is other
  traffic, which is E5.

**Decided on 2026-12-05, built and run the same day (results below):**

| | Level 1 | Level 2 | Level 3 |
|---|---|---|---|
| The level goes up when the usage is above | 65 % | 78 % | 90 % |
| The level comes down from it when the usage is at or below | 55 % | 68 % | 80 % |

- The first and the last threshold are the decision (start at 65 %, the
  last level at 90 %); 78 % for the middle one is my choice, halfway
  between them.
- The level comes down only when the usage is 10 points or more below
  the threshold of the level it is at. In between it stays.
- It still goes up at once, and by more than one level if the usage
  asks for it. Coming down it can also pass several levels at once.
- Every result above this point is from the first function (45, 70 and
  90 %, no margin).

### The new function: no more flipping, 3 clients settle at the number 4

Run on 2026-12-05 on the new build, `NumCPUs=4`, change lines on, 300
statements per thread. The levels are read from both node logs.

| Run | Statements per second | Average | p95 | Scans started | Level, node 1 | Level, node 2 | Changes of the level, node 1 / node 2 |
|---|---|---|---|---|---|---|---|
| `q3.sql`, 1 client | 22.92 | 43.61 ms | 46.99 ms | 318.6 | 0 for 94 % | 1 from the first sample to the end | 4 / 2 |
| `q3.sql`, 3 clients | 29.38 | 102.10 ms | 109.44 ms | 156.8 | 2 for 98 % | 2 from the first sample to the end | 7 / 2 |
| `q3_ps16.sql`, 3 clients | 32.70 | 91.57 ms | 100.44 ms | 406 | 2, then 3 at the end | 2, then 3 for two thirds | 5 / 4 |

- **The flipping is gone.** The run with 3 clients has 7 and 2 changes
  of the level where the first function had 125 to 157, and its p95 is
  7 % above its average where it was 19 to 23 %.
- **3 clients settle at level 2, the number 4.** That is 10 % fewer
  statements per second than the full number in the same session
  (29.38 against 32.70) and a p95 9 % higher. By the rule of this
  section the throughput is just outside (10.2 %) and the p95 inside.
- **What I expected was wrong.** I expected mostly level 1. At the
  share of 1 the usage stayed above 68 % but for two samples on node
  1, so the level did not come down. This is the state of run 1 of the
  first function, not that of the `q3_ps4.sql` run, where the usage
  was at or below 70 % for 60 % of the time; why those two differ is
  still not known.
- **One client still lowers its own number, on one node.** Its usage
  at the full number is 55 to 69 %, right at the first threshold.
  Node 2 saw 69 % in the first sample, went to level 1 and never
  came down (that needs 55 %); node 1 stayed at level 0 but for two
  short visits. The statements alternate between the nodes, so half of
  them ran with half the number: 318.6 scans started, where the levels
  predict 318, and 43.61 ms between the 41 ms of the full number and
  the 47 ms of half of it.
- **At the full number 3 clients keep the nodes 81 to 91 % busy.** In
  the `q3_ps16.sql` run node 2 reached level 3 at 91 % and stayed
  there, since the usage never came down to 80 %.
- This session is about 6 % faster than the one before it for the same
  statement (`q3_ps16.sql` 32.70 against 30.79), so runs compare within
  a session only.

Not run in this session: `q3_ps4.sql` and `q3_ps8.sql` with 3 clients,
which would say what levels 2 and 1 give here, and `q3_ps16.sql` with
one client.

**Decided on 2026-12-05: the function stays as it is** (65, 78 and
90 %, margin 10). The 10 % at 3 clients and the one client that runs at
half its number on one node are accepted. A first threshold of 75 %,
above what one client makes, was considered and not taken.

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
thresholds and the number at low usage (two per CPU). It needs the
**[level]** readings of the E2 runs.

First round, 2026-12-05, from the runs with 3 clients: the thresholds
went from 45, 70 and 90 % to 65, 78 and 90 %, and the level now comes
down only 10 points below a threshold (the section on 3 clients under
E2 has the runs and the reasons).

## E5: key reads and writes next to the statements

A second rondb-cli session runs a key-value load through the MySQL
server while the first runs Q3. I have only read the help line of the
load commands, so check the arguments before the first run:

```
.load_sql 4 1000 10                       once
.bench_sql_cont 8 1000 10 0 120           reads only, for 120 seconds
```

Choose the threads of the load so that a reading with the load alone
shows the block threads between 50 and 65 % busy: below the first
threshold, so that the level is 0 until Q3 adds its own usage. Then, with the load running each time:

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
