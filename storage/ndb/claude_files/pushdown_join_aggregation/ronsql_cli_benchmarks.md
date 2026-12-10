# RonSQL CLI Benchmarks (`.bench_ronsql` / `.bench_sql <name>`)

Benchmarks for RonSQL pushdown-aggregation / CTE queries, run from the
`rondb-cli` interactive shell against the TPC-H data model. The goal is to
measure end-to-end RonSQL query latency (microsecond precision) for
Feature-Store-style workloads and for TPC-H queries rewritten with CTEs,
as a foundation for understanding where time is spent in RonSQL phases and
in the RonDB data nodes.

`.bench_sql <name>` is the comparative twin: the same named queries executed
by the **MySQL server** over the same tables. Three comparisons matter:

1. `.bench_ronsql X` vs `.bench_sql X` — RonSQL pushdown vs MySQL on
   identical SQL. If RonSQL is slower, there is a RonSQL performance issue
   to investigate.
2. `.bench_sql cte_tpch_qN` vs `.bench_sql tpch_qN` — the CTE rewrite vs the
   official TPC-H formulation, both on MySQL: the cost/benefit of the
   rewrite itself.
3. `.bench_ronsql tpch_qN` vs `.bench_sql tpch_qN` — RonSQL's best shape vs
   MySQL's official shape: the end-user view.

A fifth family, `core_*` (RONDB-1121 M3.0, `fs_ronsql/m3_plan.md`), isolates
the engine primitives the shapes above are built from — PK lookup, IN lists
on the PK and on a secondary index, ordered-index range, pass-through drain,
AVG, full scans with and without a row filter, few and many groups — one
access path per entry with plan pins; and `fs_hw_*` (`fs_ronsql/benchmarks.md`)
are the Hopsworks serving shapes over the `fs_bench` data set.

## Implementation

| File | What |
|------|------|
| `tools/rondb-cli/internal/shell/ronsql_bench.go` | Shared query registry (`ronsqlBenchQueries`), RonSQL runner (`runBenchRonSQL*`), MySQL runner (`runBenchSQLNamed`/`runBenchSQLQuery`), completion |
| `tools/rondb-cli/internal/shell/query_inspect.go` | Query inspection: `.list_query_ronsql`/`.list_query_sql`, `.query_ronsql`/`.query_sql <name>`, `.explain_ronsql`/`.explain_sql <name>` |
| `tools/rondb-cli/internal/shell/repl.go` | `.bench_ronsql` dispatch, `.bench_sql` named-form dispatch (non-numeric first arg), query-inspection dispatch, `.help internal` text, autocomplete |
| `tools/rondb-cli/internal/shell/help_bench.go` | `.help bench`: an overview that names the benchmarks, and a page on each (`.help bench rondis` / `sql` / `rdrs` / `ronsql` / `tpch` / `fanout` / `fs`, and `phases`, `cluster`). Every page fits a screen, at most 40 lines of 92 columns, which `TestBenchHelpPages` checks: a page that grows past that is cut or split |
| `tools/rondb-cli/internal/shell/tpch.go` | `.load_tpch`: DDL with the secondary indexes (see below) and the data generators, which follow the TPC-H data rules |
| `tools/rondb-cli/internal/shell/tpch_bench.go`, `tpch_queries.go` | `.bench_tpch`: the 22 TPC-H queries in official, original and rewritten form, on RonSQL and MySQL (see "TPC-H, all 22 queries") |
| `tools/rondb-cli/internal/client/rest.go` | `RestOptions.Timeout` (benchmark clients use a build-time timeout instead of the default 30s) |
| `tools/rondb-cli/internal/client/mysql.go` | `MySQLOptions.Database` (per-benchmark connections default to the query's schema) |

RonSQL queries execute over the RDRS REST endpoint `POST /0.2.0/ronsql` with
`database: "tpch"`, `outputFormat: TEXT`; recorded latency is the wall-clock
time around the HTTP request (RDRS + RonSQL parse/prepare/execute +
data-node execution + result transfer). SQL queries execute over per-thread
MySQL connections (`database/sql` + go-sql-driver); recorded latency is the
wall-clock time around query execution including full result drain. The
shared `LatencyCollector` reports min/avg/max and p95/p99/p99.9; values
under 1 ms print in microseconds.

Both runners share the registry, {KEY}/{KEY2} substitution, warmup,
progress reporting, and the results format.

## Usage

### Starting a benchmark cluster via MTR

`mysql-test/suite/rdrs2-ronsqltpch/t/ronsql_bench_setup.{test,cnf,result}`
provides a one-command cluster (mysqld + ndbmtd + RDRS, auth disabled) with a
benchmark-scale memory config (`TotalMemoryConfig=10G`, `DataMemory=4G`,
mirroring `suite/ndb/t/ndb_setup_large.cnf`):

```
cd mysql-test
./mtr --suite=rdrs2-ronsqltpch ronsql_bench_setup --start-and-exit
grep ServerPort var/rdrs.1.1_config.json   # RDRS REST port (no-TLS instance)
```

Connect the CLI with `--mysql-port <MASTER_MYPORT> --rdrs-port <ServerPort>
--no-rondis`.

### Running the benchmarks

```
cd tools/rondb-cli && go build -o rondb .   # build
./rondb                                     # start shell

.load_tpch 1 8 200            # load TPC-H scale factor 1 with 8 threads
.bench_ronsql                 # list RonSQL queries
.bench_sql list               # list SQL (MySQL-executed) queries
.bench_ronsql fs_point 4 100  # 4 threads x 100 requests via RonSQL
.bench_sql fs_point 4 100     # the same query via the MySQL server
.bench_sql cte_tpch_q15       # Q15 CTE rewrite via MySQL
.bench_sql tpch_q15           # official TPC-H Q15 via MySQL
.bench_ronsql all 1 10        # all RonSQL-capable queries sequentially
.bench_sql all 1 10           # all queries via MySQL sequentially
```

`.bench_sql` keeps its original numeric form for the key-value benchmark
(`.bench_sql [T] [N] [R] [W]`); a non-numeric first argument selects the
named analytics form (`.bench_sql <name> [T] [N]`, default 1 thread x 10
requests).

`.bench_ronsql @<file> [T] [N] [database]` runs the one statement a file
holds, for a rewrite that has no entry in a registry yet (added
2026-12-03). The run is the run of a named query: the warmup request, the
loop, the latency figures and the phase breakdown, so the figures compare
with those of `.bench_ronsql <name>` and of the RonSQL side of
`.bench_tpch`. A single statement typed into the shell or sent with
`ronsql_cli` does not: it is one request, and it has the costs the warmup
request takes here. The database is `tpch` unless the fourth argument
names another; the statement is sent as written, no placeholder is filled
in; the path may start with `~/` and has no blanks.

`.bench_tpch @<file> [T] [N] [engine]` runs the same file as a form of a
query is run: on RonSQL and on the MySQL server (or the one engine
named), in `tpch`, with the DBSPJ counters of each. RonSQL statement
hints the statement starts with (`FRAGS_PER_WORKER = n`,
`PARALLEL_SCANS = n`) go to RonSQL only.

Every benchmark starts with a **warmup request** that validates the query
(unsupported RonSQL shapes fail immediately with the RonSQL error message),
primes caches, and prints the warmup latency + result row count. The timed
run follows.

Queries with `RandKey` substitute a random key per request (`{KEY}`
placeholder; `{KEY2}` = `{KEY}` + span for segment queries). The key range
is discovered via `KeySQL` over the MySQL connection at benchmark start.

### Inspecting the queries

```
.list_query_ronsql            # query names + descriptions (RonSQL namespace)
.list_query_sql               # query names + descriptions (SQL namespace)
.query_ronsql fs_batch        # print the SQL fs_batch represents
.query_sql tpch_q15           # print the official Q15 SQL
.explain_ronsql fs_batch      # RonSQL EXPLAIN (plan only, not executed)
.explain_sql tpch_q15         # MySQL EXPLAIN + SHOW WARNINGS
```

`.query_*` prints the registry entry (category, database, cross-namespace
name, SQL template, `{KEY}`/`{KEY2}` semantics). `.explain_*` substitutes a
deterministic sample key (the same seed-1 key the benchmark warmup uses) and
asks the engine for its plan: `.explain_ronsql` posts the unmodified query
with `explainMode: FORCE` and `outputFormat: TEXT` (RonSQL prints the plan
without executing; JSON EXPLAIN output is not implemented), while
`.explain_sql` runs `EXPLAIN` on a dedicated connection with the query's
schema as default database, then `SHOW WARNINGS` — where NDB reports
pushed-join status and the reasons a join could not be pushed. MySQLOnly
entries are rejected by `.explain_ronsql` with a redirect to `.explain_sql`.

**Important:** if the `tpch` database was loaded with an older CLI build, run
`.drop_tpch` and reload — the DDL now includes secondary indexes
(`orders(o_custkey)`, `orders(o_orderdate)`, `lineitem(l_suppkey)`,
`lineitem(l_shipdate)`, `supplier(s_nationkey)`, `customer(c_nationkey)`)
that the CTE-body index-scan planning (Phase I.9) and the recent-window fs
queries rely on. `CREATE TABLE IF NOT EXISTS` silently skips existing
tables.

## Data model

The CLI loader (`.load_tpch [SF]`) creates database `tpch` with the 8
standard TPC-H tables (unprefixed names). At SF=1: 150k customers, 10k
suppliers, 200k parts, 800k partsupp, 1.5M orders, about 6M lineitems, plus
fixed nation (25) and region (5).

Since 2026-11-27 the generators follow the TPC-H data rules (specification
clause 4.2.3), so the 22 queries with their standard substitution
parameters select the share of rows they select on dbgen data:

- an order has 1 to 7 lineitems (4 on average); order keys use the first 8
  of every 32 values (`tpchOrderKey`); `o_custkey` is never a multiple of 3,
  so a third of the customers have no orders;
- a lineitem's supplier is one of its part's four partsupp suppliers; its
  ship, commit and receipt dates follow the order's date (`o_orderdate` is
  uniform from 1992-01-01 to 1998-08-02); return flag and line status follow
  the dates, `o_orderstatus` the line statuses, `o_totalprice` the lines;
- `p_type` has three syllables, `p_brand` follows `p_mfgr`, `p_retailprice`
  is the function of the key, phone numbers start with the nation key
  plus 10;
- comments are text of the TPC-H grammar (about 1 order comment in 100
  matches `'%special%requests%'`), and about 5 suppliers in 10000 carry
  `Customer ... Complaints`.

The values are not dbgen's own: every row is generated from a random stream
seeded by the table and the row number (`tpchRand`), so a load gives the
same database whatever the thread count and batch size, but query results
differ from the published TPC-H answers. The word weights of the text
grammar were written from memory of dbgen's `dists.dss` and not compared
with that file. `tools/rondb-cli/internal/shell/tpch_test.go` checks the
rules above on generated rows.

**CHAR values are sent filled with spaces.** The loader writes through the
REST server's `batchwrite`, and until 2026-11-28 the REST server filled the
unused bytes of a `CHAR` column with NUL (`set_col_value` in
`rest-server2/server/src/db_operations/pk/common.cpp`, the `Column::Char`
case: one code path for a key and for a written column), where MySQL fills
them with spaces. A value written short was therefore stored as another
value: `'R'` in a `CHAR(1)` of utf8mb4 is the four bytes `52 00 00 00`, and
MySQL reads it back as a string of four characters. An equality condition
still matches on both engines (Q2's `r_name = 'EUROPE'` returned its 100
rows on each), because a NUL has no weight in `utf8mb4_0900_ai_ci`, but the
two engines return the value differently: the
MySQL server cuts it to the declared length when it groups or sorts
(`'A'`), RonSQL returns all the bytes (`'A\0\0\0'`). `.load_tpch` reads the
length in bytes of each `CHAR` column from `information_schema.COLUMNS` and
sends the value filled with spaces to that length (`tpchPadChars`), which
leaves the REST server nothing to fill, so a load is right on a REST server
without the fix too.

The REST server fix (2026-11-28): `set_col_value` and the index-scan value
encoder (`GenerateBinary` in `rdrs_dal.cpp`) fill a `CHAR` value with the
column character set's space, for a written column, a key and an index
bound alike. A NUL-filled key is the key of a row MySQL wrote only where a
NUL has no weight (the `utf8mb4_0900` collations); in `latin1` or
`utf8mb4_general_ci` it is another key, so `pk-read` did not find the row
and `pk-write` added a second one. That reasoning is from reading
`NdbSqlUtil::strnxfrm_hash`, not from a run. A row that an older REST
server wrote with a short `CHAR` key in such a collation keeps its
NUL-filled key and is not found by the fixed server (nor was it by MySQL).
Test: `TestBatchWriteCharFilledWithSpaces` in
`rest-server2/server/test_go/internal/integrationtests/batchwrite/char_fill_test.go`.

Data loaded before 2026-11-27 must be dropped and reloaded: it has other
order keys (multiples of 4) and none of the dependencies above. Data loaded
before 2026-11-28 must be reloaded too: its `CHAR` values are filled with
NUL. `.bench_tpch` warns when it finds such data. Note this
is a different physical schema from `block_unit_test/load_tpch.cpp` (which
uses `test.tpch_*` tables).

Since 2026-11-30 `lineitem` is created with `PARTITION BY KEY (l_orderkey)`
and `partsupp` with `PARTITION BY KEY (ps_partkey)`; the other six tables
keep the default, their whole primary key. See "Partitioning of lineitem
and partsupp" below for why and what it gives. The forms run on a load
with the old partitioning and return the same rows; `.bench_tpch` tells
when it finds one (`tpchNotePartitioning`), since the timings differ.

## Query set

A fifth family, `fs_hw_*` (RONDB-1121 E5), is not TPC-H based: the
Hopsworks feature-store serving shapes over the `fs_bench` data set
loaded by `.fs_load`, generated at init from the feature-store emitter
(`internal/fsq/cases/bench.go`, golden dump
`internal/fsq/cases/testdata/fs_hw_registry.golden`).  `.bench_ronsql
fs_hw` / `.bench_sql fs_hw` run the category; `all` includes it only when
`fs_bench` exists.  Design, placeholders, plan pins and results:
`storage/ndb/claude_files/fs_ronsql/benchmarks.md`.  The same framework carries the
correctness side: the case matrix (`.fs_verify`), vectors (`--vectors`),
the Java corpus (`--golden`), the fuzzers (`.fs_fuzz spec|envelope`) and
the requirements acceptance report (`.fs_verify --requirements`); see
`storage/ndb/claude_files/fs_ronsql/CLAUDE.md` for the index.

RonSQL-capable queries respect the RonSQL CTE envelope (see
`cte_test_authoring_guide.md`): aggregating main SELECT, complete-key CTE
equijoins, no HAVING / AVG / DISTINCT. ORDER BY (targets must be GROUP BY
columns or aggregate output aliases) and LIMIT ARE supported on aggregate
main SELECTs — the sort/limit runs in the RDRS ResultPrinter over the
aggregated groups (`ronsql_orderby_limit_plan.md` has the full shape
inventory; projection-only and single-table non-aggregate shapes remain
out). `SUM(DECIMAL)` in CTE bodies is used freely — the D1 fix widens
scale-0 to exact BIGINT and scale>0 to DOUBLE.

### Online Feature-Store-style (`fs_*`)

Online serving workloads: CTEs compute per-entity aggregate features joined
to entity tables, with **filters bounding the work** to hundreds .. tens of
thousands of source rows (RonDB is an online feature store; full-table
sweeps belong in `offline_fs_*`).

| Name | Shape | Source rows (SF=1) | Engines |
|------|-------|--------------------|---------|
| `fs_floor` | Single-table `COUNT(*)` over region (5 rows) — fixed-overhead floor; the denominator for phase-timing analysis | 5 | both |
| `fs_point` | CTE body filtered `o_custkey = <random>`, scalar main agg (MIN / MAX only, so RonSQL flattens it into the single-table aggregate, RONDB-1124 C2) | ~10 orders | both |
| `fs_point_cte` | `fs_point` plus an outer `COUNT(*)`, which keeps it on the single-group CTE path | ~10 orders | both |
| `fs_batch` | Per-entity feature vectors for a random 100-customer segment ({KEY}/{KEY2} range in CTE body + main WHERE), `GROUP BY c_custkey` | ~1k orders, 100 output rows | both |
| `fs_freshness` | Two CTEs (lifetime + last-order) over a random 500-customer segment, joined to the same customer range | ~10k orders | both |
| `fs_supplier` | Per-supplier features over a 3-day `l_shipdate` window (index scan), joined to one random nation's suppliers | ~7k lineitems, ~400 suppliers | both |
| `fs_nation` | Recent-window (`o_orderdate >= 1998-06-01`, index scan) per-customer CTE joined to one nation's customers, `GROUP BY c_mktsegment` | ~40k orders | both |
| `fs_topk` | Recent-spend CTE joined to customer, projection-only, client-side `ORDER BY recent.spend DESC LIMIT 100` | thousands | both |
| `fs_minmax` | Datatype-heavy MIN/MAX (DECIMAL prices, DATE ship dates, DECIMAL qty) over a 3-day `l_shipdate` window, re-aggregated per supplier nation | ~7k lineitems | both |
| `fs_dnf` | 4-disjunct DNF in the CTE body WHERE (`o_orderstatus`/`o_totalprice`/`o_orderpriority`) over a random 200-customer segment — interpreter filter cost | ~2k orders | both |
| `fs_history` | Order-history page for a 200-customer segment, single-table projection, client-side `ORDER BY o_orderdate DESC LIMIT 1000` (idx_orders_custkey serves the range, not the order) | ~2k orders | both |
| `fs_latest` | Latest 100 orders: single-table projection, no WHERE, `ORDER BY o_orderdate DESC LIMIT 100` — SF_OrderBy index-order streaming on idx_orders_orderdate, early close at the LIMIT, no client-side sort (plan Phase 4b) | ~100 orders read per fragment batch | both |

`fs_topk` ran in an interim aggregate-form rewrite (`GROUP BY c_custkey,
c_name` with `MAX()` as the per-unique-key identity) while projection-only
ORDER BY was unsupported; `ronsql_orderby_limit_plan.md` Phase 3 shipped
the buffered client-side sort for pass-through shapes, so the natural
projection-only form is restored.  `fs_history` (single-table projection +
ORDER BY + LIMIT) unlocked on the same phase — both benchmarks now buffer
rows client-side, sort with NdbSqlUtil comparators, and cut at the LIMIT
via partial_sort.  Note the aggregate-path LIMIT is a print-time cutoff,
not a scan reduction (early close is Phase N / I.14); the pass-through
LIMIT-without-ORDER-BY path does close the scan early (plan Phase 2).
`fs_latest` (plan Phase 4b) is the index-order counterpart: when the
planner's ordered index delivers the ORDER BY order (ORDER BY list = the
index columns after any leading equality-bound columns, one direction),
the single-table pass-through scan runs with `SF_OrderBy [| SF_Descending]`
— the NDB API merge-sorts the per-fragment ordered scans — and the drain
streams with the Phase 2 LIMIT cutoff, so a top-N reads roughly one batch
per fragment and never buffers.  `.explain_ronsql fs_latest` prints
`ORDER BY: index order (SF_OrderBy | SF_Descending merge ...)`;
`.explain_ronsql fs_history` prints `ORDER BY: client-side sort ...`
because its WHERE-chosen index (idx_orders_custkey) is not in date order.

### Offline Feature-Store-style (`offline_fs_*`)

Offline feature materialization: full-table per-entity CTEs re-aggregated
across the entity table (the former `fs_batch`/`fs_multi`/`fs_join_body`/
`fs_anti`/`fs_scalar`, renamed).

| Name | Shape |
|------|-------|
| `offline_fs_batch` | Per-customer CTE (COUNT/SUM/MAX over 1.5M orders) joined to 150k customers, `GROUP BY c_mktsegment` |
| `offline_fs_multi` | Two CTEs (lifetime stats + date-filtered recent stats) both joined to customer |
| `offline_fs_join_body` | CTE body = `lineitem JOIN orders` with WHERE, `GROUP BY l_suppkey`; joined to supplier. **Exploratory**: real-table⋈real-table CTE bodies are grammatically supported but not covered by existing MTR |
| `offline_fs_anti` | `customer LEFT JOIN recent-orders-CTE WHERE cnt IS NULL, GROUP BY nation` (churn detection, Phase K anti-join) |
| `offline_fs_wide` | 7-aggregate per-customer CTE re-aggregated into 10 output columns `GROUP BY c_mktsegment` (result-width cost) |
| `offline_fs_chain` | Three-level chained CTE-of-CTE (per-customer → rollup → scalar reduce): CTE materialization + redistribute cost per chain phase |
| `offline_fs_scalar` | Scalar `COUNT/SUM/MAX/MIN` reduce over the per-customer CTE (pure materialization + redistribution cost) |

### TPC-H with CTEs (`tpch_q*` in `.bench_ronsql`, `cte_tpch_q*` in `.bench_sql`)

Five TPC-H queries whose official formulation contains a subquery or derived
table, rewritten as CTEs. Deviations from the official queries (needed to
stay in the envelope) are listed per query.

| Name | Original subquery construct | Deviations |
|------|------------------------------|------------|
| `tpch_q2` | Correlated `ps_supplycost = (SELECT MIN(ps_supplycost)...)` → per-part `min_cost` CTE | The final self-join back to the supplier achieving the min cost needs a col-vs-CTE-output equijoin (unsupported); instead reports min/max min-cost per manufacturer for size-15 parts. Region/type filters dropped (kept: `p_size = 15`). `ORDER BY p_mfgr LIMIT 100` mirrors the official ordering + LIMIT |
| `tpch_q11` | `HAVING SUM(...) > (SELECT SUM(...) * fraction)` → per-supplier `stock` CTE | HAVING-vs-scalar comparison unsupported; stock value uses `SUM(ps_availqty)` (exact int) instead of `ps_supplycost * ps_availqty` (expression-of-DECIMAL SUM in CTE body unproven). Nation filter as main-query WHERE `s_nationkey = 7` (GERMANY) |
| `tpch_q13` | Derived table `(SELECT c_custkey, COUNT(o_orderkey) ... LEFT JOIN ... GROUP BY)` → `c_orders` CTE | Reports scalar distribution stats (COUNT/SUM/MIN/MAX) over the LEFT JOIN with NULL injection. When the entry was written, `GROUP BY` on a CTE aggregate output was not supported; it is now (`ronsql_cte_cross_filter_groups` cg-4), and `.bench_tpch` Q13 uses it for the histogram |
| `tpch_q15` | `revenue` view + `total_revenue = (SELECT MAX(total_revenue)...)` → date-filtered `revenue` CTE, main SELECT is the scalar MAX | Revenue is `SUM(l_extendedprice)` instead of `SUM(l_extendedprice * (1 - l_discount))` (expression-of-DECIMAL SUM in CTE body unproven); the supplier join back to the max is the same col-vs-CTE-output limitation as Q2 |
| `tpch_q22` | `NOT EXISTS (SELECT * FROM orders ...)` + scalar AVG subquery → `cust_orders` CTE anti-join | Faithful anti-join via `LEFT JOIN ... IS NULL`; the `c_acctbal > (SELECT AVG(...))` threshold is a fixed `> 0.00`; phone-prefix `SUBSTRING` filter replaced by `GROUP BY c_nationkey`. `ORDER BY c_nationkey` mirrors the official `ORDER BY cntrycode` |

### Official TPC-H (`tpch_q*` in `.bench_sql`, MySQL only)

The official formulations — region/nation joins, correlated subqueries,
HAVING-vs-scalar, derived tables, ORDER BY/LIMIT — with the TPC-H
validation literals (the data follows the TPC-H rules, see "Data model").
These five entries predate `.bench_tpch`, which has all 22 queries:

- **Q2**: region EUROPE, `p_size = 15`, `p_type LIKE '%BRASS'`, ORDER BY +
  LIMIT 100.
- **Q11**: GERMANY via nation join, `ps_supplycost * ps_availqty` value,
  HAVING vs scalar subquery with fraction 0.0001, ORDER BY value.
- **Q13**: `o_comment NOT LIKE '%special%requests%'` sets aside about 1
  order in 100.
- **Q15**: the revenue view expressed as a CTE referenced twice (view
  creation per request would not benchmark the query); otherwise faithful
  including the MAX(total_revenue) join-back and ORDER BY.
- **Q22**: phone-prefix country codes 13/31/23/29/30/18/17 (the code is
  the nation key plus 10), AVG subquery + NOT EXISTS anti-join + GROUP BY
  cntrycode.  Data loaded before 2026-09-26 gave every customer orders, so
  the anti-join found nothing (0 rows, census run 6 / 6b); reload with the
  current `.load_tpch`.

## TPC-H, all 22 queries (`.bench_tpch`)

The registry in `tpch_queries.go` has every TPC-H query in up to three
forms:

- **official**: the TPC-H formulation in MySQL dialect, with the validation
  literals. MySQL only.
- **original**: the official query as RonSQL takes it, with the same
  columns and rows. Since RONDB-1167 (2026-12-02 in the registry) it is
  the official text itself for Q1, Q3, Q5 and Q22; the others change it
  only where RonSQL needs that (a join order written as `JOIN ... ON`,
  arithmetic on constants written out, an ON equality turned around).
  Exists for the queries RonSQL runs as they are.
- **rewritten**: the query in a shape RonSQL runs, or runs faster.

The original and rewritten forms are SQL that mysqld accepts too, so each
runs on both engines.

**Status of the registry: written from the source, not yet run.** The
verdicts below come from reading `RonSQLParser.y`, `RonSQLPreparer.cpp`,
`QueryPlanner.cpp` and the MTR suites on 2026-11-27. No statement had been
executed when this was written. `.bench_tpch verify` is the test; record
its outcome here when it has run.

First `verify` run, 2026-11-28, debug build, scale factor not checked (a
later load that day held scale factor 0.2): Q1 (both
forms) and Q2 (rewritten) executed on both engines and were reported as
different. The numbers agreed (the Q1 sums to 15 digits); the difference
was in the `CHAR` columns, filled with NUL by the load (see "Data model").
Nothing in those three results points at RonSQL. The outcome of the other
statements and of a run on reloaded data is not recorded yet. Q1 took
6.2 s on RonSQL and 35 s on the MySQL server in that run (5.6 s and 34 s
for the rewritten form); a debug build, so not a benchmark number.

Same run, Q18 rewritten: RDRS stopped (`RonSQL CRASH ... EOF`) on the NDB
API assertion `(tupleId & skipTupleFlag) == 0` in
`NdbResultStream::buildResultCorrelations`, reached from
`RonSQLPreparer::execute_passthrough_drain`. Cause: DBLQH gave a row of a
CTE scan the number of its group in the whole scan as correlation id
(`cteScanEmitResults`, `params.correlation = groupIdx`). DBSPJ and the API
keep 16 bits of the id and find a row among the rows of its batch with it;
bit 15 is the API's skip flag and DBSPJ uses the id as a position in a map
of 4096 entries (`add_to_map`). Q18's CTE has one group per order, about
750000 per data node, so most rows had an id the protocol has no room for.
MTR did not see it because its CTEs that reach the API as rows stay under
32768 groups per node. Fix (2026-11-28): the id is the row's number in its
batch, as for a table scan (a batch is at most 256 rows). Test:
`mysql-test/suite/ronsql_cte/t/cte_scan_row_ids.test`. Not looked at: the
"all nodes" variant of the scan (`m_cteScanAllNodes`), where one DBSPJ
request reads several nodes' groups in one batch and each node numbers
from 0; and the scan loop itself, which walks every rejected group in one
signal execution (all 750000 for a filter that keeps few).

Official Q2 on the MySQL server, 2026-11-28, release build, scale factor
0.2: `ERROR 1296 (HY000): Got error 4117 'Could not start transporter,
configuration error' from NDBCLUSTER`, on each of three runs. 4117 is here
`Err_OutstandingResultsMismatch` of `NdbQueryOperation.cpp`, which shares
the number with that unrelated message; mysqld's log has `ERROR:
outstanding results mismatch: -1 after delta=0, confReceived=true`, a
SCAN_TABCONF that counts one row fewer than the API received. mysqld runs
Q2's correlated subquery once per outer row as a pushed join with "Using
pushed join aggregation". Smallest case found:

```sql
SELECT p.p_partkey,
       (SELECT MIN(ps2.ps_supplycost)
        FROM partsupp AS ps2, supplier AS s2
        WHERE ps2.ps_partkey = p.p_partkey
          AND s2.s_suppkey = ps2.ps_suppkey) AS m
FROM part AS p WHERE p.p_partkey IN (38849, 1305);
```

Tried with Q2's own four-table subquery in that statement: it returns for
one outer row, alone with a constant key, and for the two outer rows with
`SET ndb_join_pushdown_aggregate = OFF`; with that setting the official Q2
returns its 99 rows. That points at the second execution of the pushed
aggregation. Not analysed further and not fixed; a debug build has an
`assert(false)` at that check. The server had `ON` from the `my.cnf` of
the `ronsqlcrunch` suite; `.bench_tpch` now runs MySQL with `OFF` unless
`--join-pushdown-aggregate` is given, so the official Q2 fails there only
with the flag.

### Commands

```
.load_tpch 1 8 200            # the data (reload if loaded before 2026-11-28)
.bench_tpch                   # the 22 queries: which run, in which form
.bench_tpch missing           # RonSQL features the official queries need
.bench_tpch show q9           # the forms of Q9, why, and what differs
.bench_tpch indexes           # secondary indexes the RonSQL forms use
.bench_tpch check             # RonSQL parses and plans every form (EXPLAIN)
.bench_tpch verify            # run each once on both engines, compare results
.bench_tpch verify q18        # ... one query (also: check q18)
.bench_tpch original 1 3      # phase 1: original forms, RonSQL and MySQL
.bench_tpch rewritten 1 3     # phase 2: rewritten forms, RonSQL and MySQL
.bench_tpch rewritten q4 q18 1 3  # ... the named queries only
.bench_tpch all q5 1 3 --show # ... printing the SQL of each statement
.bench_tpch all q5 1 3 --straight  # ... MySQL joins in the statement's order
.bench_tpch explain q5 rewritten mysql --straight
.bench_tpch all q5 1 3 --join-pushdown-aggregate  # ... MySQL aggregates in the data nodes
.bench_tpch all 1 3           # both phases
.bench_tpch all 1 3 ronsql    # ... on one engine (ronsql | mysql | both)
.bench_tpch official 1 1      # the official formulations on MySQL
.bench_tpch q5 4 10           # every form of one query
.bench_tpch explain q5 rewritten mysql
```

`check`, `verify` and the run commands (`original`, `rewritten`, `all`,
`official`) take query names and then run those only: `q4`, `q4 q18` or
`q4,q18`. Without one they run every query. In a run the `q` is required,
since a bare number is the thread or request count. The same commands take
`--show`, which prints the SQL of each statement before it runs; without
the flag a run names the query and the form only (`.bench_ronsql` and
`.bench_sql` still print their statement).

`--straight` (on `verify`, a run, and `explain ... mysql`) makes the MySQL
server join in the order the statement names its tables: the client puts
`STRAIGHT_JOIN` after every `SELECT` of the text it sends to MySQL, since
the option fixes the order of one query block (the main query, a CTE body,
a subquery). RonSQL gets the statement unchanged. Without the flag MySQL's
optimizer picks the order, and picks the same one for the original and the
rewritten form of a query whose forms differ only in table order: for Q5
it starts at the orders of the year in every region and applies the region
last, in mysqld, after the pushed join has read lineitem and supplier for
every region (EXPLAIN on a scale-factor-0.2 load, 2026-11-28; with the
flag it follows the rewritten order, nation as the root of the pushed
join). No run time was taken with the flag when this was written. The
summary of a run says when MySQL ran with the flag.

The flag changes nothing where MySQL already picks the statement's order.
Q7 rewritten is such a case: the same plan with and without it (one pushed
join of six tables, nation → supplier → lineitem → orders → customer →
nation). One run of it on MySQL (scale factor 0.2, release build,
2026-11-28, `EXPLAIN ANALYZE` with the `Ndb_api_*_session` counters): 969 ms,
of which 966 ms waiting for the data nodes; 78,593 rows (4.1 MB) received
by mysqld for 1,054 joined rows in 2 groups; grouping in mysqld under 1 ms.
RonSQL took 0.27 to 0.5 s for the same statement in single requests on a
machine whose timings varied by a factor of three between runs.

The MySQL sessions of `.bench_tpch` (a run, `verify`, `explain ... mysql`)
set `ndb_join_pushdown_aggregate`: `OFF` by default, `ON` with
`--join-pushdown-aggregate` (also `=on` / `=off`, and the variable's own
spelling). With `OFF` the MySQL server gets the rows of a pushed join and
aggregates them itself, as it always has; with `ON` the data nodes
aggregate. The setting is part of every connection the command opens, so a
run does not depend on the server's configuration: the server's own
default is `OFF`, and the `my.cnf` of the `ronsqlcrunch` MTR suite, which
the release-build cluster of 2026-11-28 ran with, sets `ON`. The summary of
a run and the head of `verify` say which one MySQL had. A server without
the variable gets no setting, and the flag is an error there. Not touched:
`ndb_pushdown_aggregate` (aggregation of a single-table query) and
`ndb_join_pushdown_aggregate_outer_join`, which stay as the server has
them. Q7's MySQL run above was taken on that cluster, so with `ON`.

Each phase ends with one table: average and p95 latency per engine, result
rows per engine, and how much faster or slower RonSQL is on the same
statement. The runs themselves are the `.bench_ronsql` / `.bench_sql`
runners (warmup, phase breakdown, error report).

`check` uses EXPLAIN, which stops before the pushed join is built. RonSQL
makes further checks there (the tables an aggregation reads, the operands
of a filter over two tables, the size of the aggregation program), and
some limits only show at run time, so `verify` is the real test. It
compares the two results cell by cell: DECIMAL and DOUBLE columns within
1e-9 relative or 1e-4 absolute (a SUM over a DECIMAL expression is a DOUBLE
in RonSQL, and RonSQL prints AVG with four decimals), everything else as
text; rows in order when the statement has an ORDER BY, as a set otherwise.

### What runs

| Query | Original | Rewritten | Result of the rewrite |
|-------|----------|-----------|-----------------------|
| Q1 pricing summary | yes, the official text | yes (table scan asked for with `USE INDEX ()`) | same |
| Q2 minimum cost supplier | no | yes, two CTEs, part read once; the main query scans the first, looks up the second and compares their costs ("Q2" below) | same |
| Q3 shipping priority | yes, the official text | | |
| Q4 order priority | yes, the official text (EXISTS as a semi-join, lineitem partitioned by `l_orderkey`) | | |
| Q5 local supplier volume | yes, the official text | yes, region first | same |
| Q6 revenue change | yes | | |
| Q7 volume shipping | no | yes, one chain, the year of `l_shipdate` as a GROUP BY key ("Q7 and Q9" below) | same |
| Q8 market share | yes, the official text: the derived table is merged, part first ("Q8 and Q9: the official text" below); needs the data node fix of 2026-11-30 (error 1872 with utf8mb4 without it, see "Q8" below) | | |
| Q9 product type profit | yes, the official text: the derived table is merged ("Q8 and Q9: the official text" below) | yes, the same join with partsupp second, so that supplier and nation are read once for a partsupp row ("Join orders of 2026-12-09" below) | same |
| Q10 returned items | yes (nation first) | yes, the revenue per customer in a CTE over the orders of the quarter, the 20 largest chosen in the CTE body ("Q10" below) | same |
| Q11 important stock | yes (the 0.0001 moved out of the subquery; both joins nation first since 2026-12-09, "Join orders of 2026-12-09" below) | yes, nation first, the join once in a CTE that the subquery reads ("Q11" below) | same (columns named `pk` and `v`) |
| Q12 shipping modes | yes | | |
| Q13 customer distribution | yes (the ON equality turned around; the derived table runs as a CTE) | yes, a CTE over orders grouped again, without customer | the group `c_count` 0 is missing, the client adds it |
| Q14 promotion effect | no | yes, two CTEs without GROUP BY and their quotient in one aggregate ("Q14" below) | same (in doubles) |
| Q15 top supplier | yes, `revenue0` first in FROM ("Q15" below) | | |
| Q16 parts/supplier | no | yes, CTE regrouped | same |
| Q17 small-quantity revenue | no | yes, two CTEs, part and lineitem read once; the main query compares their outputs ("Q17" below) | same (in doubles) |
| Q18 large volume customer | no | yes, CTE scan with lookups | same (last column named `sum_qty`) |
| Q19 discounted revenue | no | yes, three `SUM(CASE)` added in the SELECT list ("Q8 and Q19" below) | same (in doubles) |
| Q20 part promotion | no | yes, CTE scan and HAVING | same |
| Q21 waiting suppliers | no | yes, two CTEs with a group per waiting line ("Q21" below) | same |
| Q22 sales opportunity | yes, the official text (merged derived table, NOT EXISTS as an anti-join with dynamic first match, "Q22" below) | | |

13 of 22 run in their original form (Q1, Q3, Q4, Q5, Q6, Q8, Q9, Q10,
Q11, Q12, Q13, Q15, Q22), seven of them as the official text (Q1, Q3,
Q4, Q5, Q8, Q9, Q22). Q8 and Q9 do since 2026-12-08, when a derived
table that selects EXTRACT and arithmetic over columns became one that
is merged into its query ("Q8 and Q9: the official text" below); both
lost their rewrite then. The other 9 have a rewrite, each with the
columns and rows of the official text (Q2, Q7, Q14, Q16, Q17, Q18, Q19,
Q20, Q21). Rewrites left a result for the client to finish until
2026-12-08: Q14 and Q17 ("Q14" and "Q17" below), Q7 and Q9, which had a
column for each year ("Q7 and Q9" below), and Q8 and Q19, whose last
step was a
division and an addition ("Q8 and Q19" below). Q13 keeps a rewrite beside the
original form because the rewrite is faster ("Q13" below), and so do
Q10 since 2026-12-08 ("Q10" below) and Q9 since 2026-12-09 ("Join
orders of 2026-12-09" below). Q15 lost its
rewrite on 2026-12-08, when its original form ran and was the faster of
the two ("Q15" below), and Q4 the same day, when its EXISTS became a
semi-join (`semi_join_plan.md`, "Q4" below). Until 2026-12-02
(RONDB-1167 in the registry) 7 ran in their original form and no
official text passed RonSQL's parser.

### What RonSQL lacks

Features that keep the 9 from running in their original form
(`.bench_tpch missing` prints this from the registry):

| Feature | Queries |
|---------|---------|
| IN / EXISTS / correlated subqueries returning more than 1000 rows (the result is substituted as constants; NOT EXISTS runs as an anti-join under conditions, EXISTS as a semi-join when the inner table is partitioned by the correlation columns, `semi_join_plan.md`) | Q2 Q17 Q20 Q21 |
| Arithmetic over an aggregate in the SELECT list of a subquery (the main query computes it) | Q17 Q20 |
| Correlated subqueries with a join inside, several correlations, a non-equality correlation, or arithmetic on the result | Q2 Q17 Q20 Q21 |
| A subquery condition on a column of a joined table | Q2 Q18 Q21 |
| A WHERE disjunction of AND groups that reads two tables | Q7 Q19 |
| LIKE, NOT and nested AND / OR in a CASE condition | Q14 |
| `COUNT(DISTINCT col)` | Q16 |
| Aggregation that reads columns of sibling join branches | Q18 |

Spelling the original forms had to change, or the official text has and
RonSQL refuses: a join order written as `JOIN ... ON` (Q10, Q11, Q12,
Q15), a
table alias without `AS` (3), arithmetic on constants in WHERE (2),
`x NOT IN` (Q16), a qualified ON equality with the earlier table first
(Q13), a keyword as an alias (`value`, Q11), a factor inside a scalar
subquery's SELECT list (Q11), `CREATE VIEW` (Q15). Comma joins, `DATE`
literals with `± INTERVAL`, `BETWEEN`, `x NOT LIKE y` and `SELECT *` in
EXISTS parse since RONDB-1167.

No rewrite is inexact any more. Seven were until 2026-12-08. Q7 and
Q9 had a column for each year; `EXTRACT(YEAR FROM d)` as a GROUP BY key
gives them a row for each ("Q7 and Q9" below). Q8 needed that key and a
quotient of two sums, and Q19 the sum of three sums; arithmetic over
aggregates in the SELECT list gives both ("Q8 and Q19" below). Q14
needed one quotient of two sums, and an
aggregate over an expression that reads two CTEs gives it ("Q14" below).
The years of Q7, Q8 and Q9 were not reached that way. Q19's three sums
could be added that way from three CTEs, but each would scan part, and
a sum over no row is NULL where the official sum skips it; one aggregate
over the three CASEs added together is refused (CASE only as the whole
aggregate argument, `ronsql_cte_case` Tests 9 and 11). Q15 lacked an
expression aggregate as a CTE
output and a subquery that reads the CTE. Both exist since 2026-12-07
("Q11" below), the second for the first table in FROM only. The official
Q15 has `supplier` first, so its original form has `revenue0` first
("Q15" below). Q17 was thought to need HAVING in a CTE body. It does
not: the factor of its test is in an expression aggregate that is a CTE
output, and the test compares the outputs of two CTEs ("Q17" below).
Still refused, and needed by no TPC-H query: a subquery that reads a CTE
in HAVING or in a CTE body, and one compared with a column of a table
that is not first in FROM. A comparison between the outputs of two CTEs
exists since 2026-12-08, between the CTE that is first in FROM and a CTE
joined below it. It took a CTE out of Q2, whose time did not change,
and out of Q17, which became about 0.3 ms faster ("Q2" and "Q17"
below).

Rules that shaped the rewrites, each found in the preparer:

- A CTE output is a GROUP BY column, COUNT, or SUM / MIN / MAX / AVG of a
  column or, since 2026-12-07, of arithmetic (`+ - * / DIV %`) over
  numeric columns and integer constants. No CASE, GREATEST or LEAST in
  it, no HAVING, no subquery in a CTE body.
- With a CTE as the FROM table, no table below it may be a scan.
- A stored DECIMAL column cannot be compared with a CTE output, and no
  comparison with a CTE output takes arithmetic; HAVING over an aggregate
  expression does (Q20), and so does an aggregate that is a CTE output,
  on which the scan of that CTE can then be filtered in the data nodes.
  Since 2026-12-08 an output of the scanned CTE that is first in FROM
  can be compared with an output of a CTE joined below it, one column on
  each side; a factor goes into the CTE output (Q2, Q17). The exception
  since 2026-12-07: a scalar
  subquery over a CTE, alone or with one numeric constant by `+ - * /`,
  compared with an output of the CTE that is first in FROM (Q11, Q15).
- A CASE condition is one comparison, a flat AND or a flat OR; its atoms
  may be on different tables.
- A WHERE comparison of two tables is evaluated at the last table and
  takes integer columns (FLOAT / DOUBLE on the last table): it saves no
  join (Q5), so the table that carries it goes last.
- RonSQL has no selectivity estimate: any index bound beats a table scan
  (Q1).

### Q2: one scan of part, and a note for an optimiser

Q2's rewritten form changed on 2026-11-28. The first one (two CTEs,
`min_cost` and `cand`) scanned `part` in both. The present one scans it
once: `eu` has a row per part and European supplier, `min_cost` and `cand`
read `eu`, and the main query does not join `region` again. On a
scale-factor-0.2 load (release build, single requests, the server's
execute time from `x-ronsql-phases`, medians of 25) the statement took
12.2 ms before and 8.2 ms after. Both return the same 99 rows in the same
order, on RonSQL and on the MySQL server, and they are the rows of the
official query there (run with `ndb_join_pushdown_aggregate = OFF`, see
the failure recorded above).

Where the 8.2 ms go, from statements that add one step at a time:

| Step | ms |
|------|----|
| scan of `part` with the filter (164 of 40,000 rows) | 2.2 |
| `partsupp` by key prefix (656 rows) | 0.8 |
| `supplier` lookups (656) | 1.1 |
| `nation` lookups (656) | 0.7 |
| `region` lookups with the `r_name` filter (656 → 121) | 1.3 |
| `min_cost` over `eu` | about 0 |
| `cand` | 1.1 |
| main query: `supplier` and `nation` for 99 rows, the sort | 1.0 |

**To consider when RonSQL has an optimiser (decided 2026-11-28: not
before, and that is far ahead).** The `nation` and `region` lookups per
partsupp row, 2.0 of the 8.2 ms, only test whether the supplier's nation is
one of five. With

```sql
AND s1.s_nationkey IN (SELECT n1.n_nationkey FROM nation AS n1
                       JOIN region AS r1 ON r1.r_regionkey = n1.n_regionkey
                       WHERE r1.r_name = 'EUROPE')
```

in place of the two joins, the subquery runs once and its values become a
filter on `supplier`. Measured with the five keys typed in as constants:
the chain part → partsupp → supplier takes 4.0 ms instead of 6.1 ms with
the two lookups, and the subquery alone 0.3 ms, so about 1.8 ms of the
8.2. RonSQL refuses the statement today ("A WHERE condition with a
subquery ... on a column of a joined table is not supported; only
conditions on the first table in FROM can use a subquery"), the "subquery
condition on a column of a joined table" row of the table above. The
optimiser's part is to make the choice without being told: replace a chain
of lookups into small tables that ends in a filter by the list of keys
that pass, when the list is short. That needs the row counts RonSQL does
not have (see "no selectivity estimate" above).

**2026-12-03: the supplier's columns travel through the CTEs.** `eu`
reads `supplier` and `nation` for every row, so it now carries the columns
of the result (`s_acctbal`, `s_name`, `s_address`, `s_phone`, `s_comment`,
`n_name`) as GROUP BY columns, `cand` carries them on, and the main query
filters and sorts `cand` without a join. Measured by the maintainer at
scale factor 0.2 with `.bench_tpch rewritten q2 1 100 ronsql` and
`.bench_ronsql @<file> 1 100` (average latency of 100 requests, first
batch from `x-ronsql-phases`):

| Form | Latency | First batch | Rows RonSQL receives |
|------|---------|-------------|----------------------|
| before (main query joins `supplier` and `nation`) | 7.48 ms | 6.97 ms | 297 |
| after | 7.14 ms (7.2 ms in a first run) | 6.64 ms | 99 |

Both return 99 rows, and `.bench_tpch verify q2 rewritten` reports the
rows of the new form as MySQL's, in the same order (2026-12-03).
`s_acctbal`, a DECIMAL, is now a GROUP BY column of two CTEs and the first
sort key of the main query, and it prints and sorts as before.

Where the time of the form before went, the same day, each statement run
with `.bench_ronsql @<file> 1 100`:

| Statement | Latency |
|-----------|---------|
| `part` with both conditions, counted | 2.44 ms |
| `part` with `p_size = 15` only, counted | 2.46 ms |
| `part` and `partsupp`, counted | 3.12 ms |
| `part`, `partsupp` and `supplier`, counted | 4.06 ms |
| the five tables of `eu`, counted | 5.65 ms |
| the body of `eu` as a query (121 groups) | 5.88 ms |
| `eu` as a CTE, read back | 6.07 ms |
| the whole statement | 7.48 ms |

- **The scan:** the LIKE costs nothing; the 2.4 ms are the 40,000 rows.
- **`nation` and `region`:** 1.6 ms for 656 lookups each (5.65 against
  4.06 ms).
- **What follows `eu`:** 1.4 ms for `min_cost`, `cand` and the main query.
- **DBSPJ per request:** 2,166 reads (656 each of `supplier`, `nation` and
  `region` in `eu`, 99 each of `supplier` and `nation` in the main query),
  535 not found (the regions that are not EUROPE), 8 fragment scans.

Tried the same day and not taken:

- **The European nation keys as a CTE**, joined to `supplier` by a CTE
  lookup in place of the `nation` and `region` joins: 7.5 ms against
  7.5 ms. Its 656 lookups are in a CTE body, which the batching of
  274c2ff6757 and 11250a065b4 does not cover.
- **A CTE keyed on (part, minimum cost)**, joined from `eu` in the main
  query in place of `cand`: 7.74 ms against 7.48 ms.
- **The five nation keys typed in**, the IN list of the note above: the
  body of `eu` alone takes 4.26 ms against 5.88 ms, and the statement
  6.14 ms against 7.74 ms (both with the CTE of the item before). That
  confirms the note's estimate. Decided 2026-12-03: not to be built, a
  list of constants does not scale.
- **An index on `p_size`:** not an index TPC-H allows (clause 1.5.7), so
  not created.

**2026-12-08: the third CTE goes.** `cand` existed only to put `eu.cost`
beside `min_cost.mc` in one row, so that the main query could compare
them. A comparison between the outputs of two CTEs (RONDB-1124, the same
day) is written into the filter of the CTE that is looked up, with the
column of the scanned CTE as a linked projection; the data nodes and the
NDB API needed no change (`testCteNdbApiFilter` Test 41). The main query
is now

```sql
SELECT eu.acctbal AS s_acctbal, eu.sname AS s_name, eu.nname AS n_name,
       eu.pk AS p_partkey, eu.mfgr AS p_mfgr, eu.addr AS s_address,
       eu.phone AS s_phone, eu.scomment AS s_comment
FROM eu
JOIN min_cost ON min_cost.mpk = eu.pk
WHERE eu.cost = min_cost.mc
ORDER BY eu.acctbal DESC, eu.nname, eu.sname, eu.pk
LIMIT 100;
```

Scale factor 0.2, one thread, 100 requests, both forms on the same
build: 3.28 ms (p95 4.23 ms) for the new form, 3.29 ms (p95 4.11 ms) for
the form with `cand`. The third CTE cost nothing that the runs show; the
new form is in the registry because it has one CTE less. An earlier run
of the new form took 3.42 ms; MySQL takes 29.08 ms for the statement; 99
rows on both engines. (The 7.14 ms of 2026-12-03 were on an older
build.) The two costs are the same DOUBLE on both sides (a MIN, and the
MIN of those), so the `=` is exact. MTR case `ronsql_cte_dd_cte_vs_cte` cc-02 has
the shape. The benchmark compared row counts; `.bench_tpch verify q2`
compares the rows.

### Q3: two thirds are the join to lineitem

Q3 runs as the official text and has no rewritten form. Measured by the
maintainer on 2026-12-03 at scale factor 0.2 on an idle machine
(`.bench_ronsql @<file> 1 100` and `.bench_tpch original q3 1 100 ronsql`,
average latency), with `orders(o_custkey, o_orderdate)` still in place:

| Statement | Latency |
|-----------|---------|
| `customer` with the segment filter, counted | 2.26 ms |
| `customer` and `orders`, counted | 13.93 ms |
| the three tables, counted | 49.74 ms |
| Q3 | 52.60 ms |

After that index was dropped ("Indexes" below) Q3 took 55.5 ms: orders is
then read through `idx_orders_custkey`, every order of a customer, with
the date filtered on the rows.

- **The join to lineitem:** 35.8 ms, about 30,000 orders that each probe
  one partition of lineitem by the primary key prefix.
- **The join to orders:** 11.7 ms with the index, about 3 ms more without.
- **Grouping:** 2,295 groups reach RonSQL, 2.9 ms with the sort.
- **DBSPJ per request:** 4 table scans of `customer` and 139 range scans
  for the two joins, no key reads.

No other form does better. Starting from orders by date reads about 49 %
of orders with a customer lookup each, starting from lineitem by ship date
about 54 % of lineitem; an index hint is taken on the first table only,
and `customer` has no index on the segment. What is left is the cost of a
range probe and how DBSPJ's rounds overlap (see "Partitioning of lineitem
and partsupp" below).

The same statements under load from other tests took 2.5 times as long
(129 ms for Q3) and showed 30,000 key reads per request in the DBSPJ
counters: the counters are those of the whole cluster.

**Parallel scans of a joined table (2026-12-03).** Within a DBSPJ worker
the join runs one step at a time. A joined table's scan was "adaptive":
it starts with as many fragments as the worker has root fragments (one,
for an aggregating join) and then follows the estimate of the rows a
batch can take, which kept orders at one fragment at a time (about 990
rows a batch, about eight batches a worker, 139 range scans a request).
Lineitem, the aggregation leaf, returns no rows and scanned its four
fragments at once after its first round. The statement hint
`PARALLEL_SCANS = n` gives the statement n fragment scans to run at once;
its workers share them, each scanning n / workers fragments of a scanned
joined table at once. Measured on Q3 (two data nodes with `NumCPUs=4`,
four workers, tables of four fragments, the index outside the rules
dropped, `.bench_ronsql @<file> 1 100`):

| `PARALLEL_SCANS` | orders, per worker | lineitem, per worker | Latency |
|------------------|--------------------|----------------------|---------|
| none (adaptive) | 1 | 4 | 55.5 ms |
| 4 | 1 | 1 | 57.7 ms |
| 8 | 2 | 2 | 46.1 ms |
| 16 | 4 | 4 | 40.9 ms |
| 32 | 4 | 4 | 40.9 ms |

- **Orders was held back:** four fragments at once instead of one is
  worth about 15 ms.
- **Lineitem's parallelism matters little:** one fragment at a time
  instead of four costs 2 ms.
- **The rule (decided 2026-12-03):** RonSQL asks for parallel scans of
  every scanned joined table (`NdbQueryOptions::setParallelScans()`).
  Without the hint the number is the data nodes'; how they set it is in
  the next point. The MySQL server's pushed joins ask for nothing and
  stay adaptive.
- **One limit for the whole statement (2026-12-04, steps 1 to 3
  implemented and run):** in the table above `PARALLEL_SCANS = 4` and
  anything below it still ran four fragment scans at once, one worker per
  fragment of the first table. `PARALLEL_SCANS` is now the number of
  fragment scans the statement may run at once, counted over all its
  workers (DBSPJ requests), and DBTC applies it when it starts the scan:
  - **Request:** a statement that asks sets one flag in SCAN_TABREQ
    (`storedProcId` bit 29) and sends the number in a word of its own,
    after the optional words in use, so its place follows from their
    flags (`ScanTabReq::getParallelScansPos`). A query that does not ask
    sends the signal it always did.
  - **Workers:** no more than the number. With a number below the
    fragments of the first table, DBTC puts those fragments into fewer
    workers (`Dbtc::startParallelScans`, the chunks in
    `sendDihGetNodesLab`). The NDB API still prepares one worker per
    fragment; those DBTC does not use end with an empty result.
  - **Share:** each worker scans number / workers fragments at once, on
    the first table and on each scanned joined table. DBTC sends the
    share with the worker's request (bits 24-31 of `fragmentNoKeyLen`).
    A first table that needs one worker (pruned to one fragment, or read
    by key) leaves the whole number to the joined tables.
  - **Without the hint** the number is two per CPU of a data node times
    the data nodes (`Dbtc::parallelScansBudget`), 16 on this cluster, and
    it now limits the first table too. Following the CPU usage is step 3.
  - **`FRAGS_PER_WORKER`** stays: a lower bound on the fragments of the
    first table per worker.
  - **Step 1 was run on 2026-12-04:** Q3 gave the expected times for
    each `PARALLEL_SCANS`.
  - **Workers over several data nodes (step 2, implemented
    2026-12-04):** with a number below the data nodes that
    hold the first table, a worker holds fragments of several nodes, so
    `PARALLEL_SCANS = 1` is one worker that scans one fragment at a time.
    DBTC sends each fragment's node with its id in the worker's fragment
    list (`ScanFragReq::makeMultiFragEntry`), and the DBSPJ first-table
    scan uses it where it took its own node. Each fragment is still
    scanned on a node that holds it. The worker runs in the DBSPJ of the
    DBTC's node when one of its fragments is scanned there.
  - **`FRAGS_PER_WORKER` above one node's fragments** uses the same
    workers: with all fragments of the first table in one worker
    (`FRAGS_PER_WORKER = 4` here) the DBSPJ work of the statement runs
    on one data node. The NDB API no longer caps it at 8 and at one
    node's fragments for a statement that asks for parallel scans; DBTC
    takes the size from the workers the API prepared.
  - **Still not reduced:** the workers of a statement that scans a CTE
    and of a sorted first-table scan; a join that returns rows has one
    worker per data node, fewer with a number below the data nodes.
  - **Step 2 was run on 2026-12-04** (reported without the numbers):
    - Q3 with `PARALLEL_SCANS = 1` is a lot slower than with 2, close to
      half the speed.
    - One worker is slower than two at the same number: Q3 with
      `FRAGS_PER_WORKER = 4` and `PARALLEL_SCANS = 2` (one worker, two
      fragments at once) is slower than `PARALLEL_SCANS = 2` alone (two
      workers, one fragment each). A worker reads its tables one after
      the other and waits at each for its slowest fragment; two workers
      keep two scans going. So DBTC's rule, as many workers as the number
      allows, is the faster one on Q3, and `FRAGS_PER_WORKER` is for
      placement.
    - With one worker both data nodes still show CPU load: the fragments
      of the first table are scanned on their primary nodes (DBTC does
      not prefer a local replica for an aggregating join), and
      statements start in either node's DBTC.
    - Q2: no difference between `PARALLEL_SCANS` 1 and 8. Its main query
      scans a CTE, so it keeps its four workers, and its one scanned
      joined table (`partsupp` in `eu`) is pruned and small.
    - Q17: 3 times slower with `PARALLEL_SCANS = 1`: one worker over
      both nodes, one fragment at a time, on two `lineitem` scans by
      `l_partkey` that visit every fragment for each key. It gains up to
      `PARALLEL_SCANS = 4` and not beyond: to 4 each step adds a worker
      (the first table has four fragments), above 4 the number goes into
      fragments at once per worker on the `lineitem` scans, which does
      not help it, where Q3 gained up to 16. Not yet checked: whether
      the block threads are already busy at 4 on Q17 (`DUMP 104006`
      shows their CPU usage).
  - **The number from the CPU usage (step 3, implemented 2026-12-04,
    built; the forced levels run in the regression test, the evaluation
    is not done):** without the hint the number is this node's
    number times the data nodes that are up. The rep thread's THRMAN
    keeps the node's number from the total CPU usage of the block
    threads over the last 100 ms (`Thrman::calculate_parallel_scans`):
    two per CPU at low usage, then half, a quarter and an eighth as the
    usage passes three thresholds (16, 8, 4 and 2 for the statement on
    this cluster). The thresholds were 45, 70 and 90 % at first. Since
    2026-12-05 they are 65, 78 and 90 %,
    and the level comes down only when the usage is 10 points or more
    below the threshold of the level it is at: runs of Q3 with 3 clients
    showed the full number to be the fastest at 80 to 90 % usage, and
    the level changing 4 to 5 times a second. With the new function
    the level no longer flips; 3 clients settle at level 2 (10 % fewer
    statements per second than the full number) and one client alone
    is at level 1 on one of the two nodes
    (`parallel_scans_eval/README.md`, under E2). It goes to the DBTC instances with
    `UPD_QUERY_DIST_ORD` every 100 ms, and DBTC reads it once, when the
    statement starts, on the node whose DBTC starts it. `DUMP 104006`
    prints the usage, the level and the number in the node log;
    `DUMP 104006 <0..3>` forces a level, any other value returns to the
    CPU usage.
  - **Regression test (recorded 2026-12-04, with its mirrors in
    `ronsql_cte_jit` and the four node group suites):**
    `ronsql_cte.ronsql_cte_dd_parallel_scans`
    (`suite/ronsql_cte/include/body_parallel_scans.inc`): the same rows
    for `PARALLEL_SCANS` 1, 2, 16 and the data nodes' number over joins,
    a CTE lookup, a root lookup, a CTE scan, `FRAGS_PER_WORKER` above one
    node's fragments and forced levels of CPU usage; one worker with
    `PARALLEL_SCANS = 1` from the DBSPJ counters. A join that returns
    rows is not in it. The EXPLAIN line of `FRAGS_PER_WORKER` changed
    with step 2, which `ronsql.ronsql_parser_cte` and its `ronsql_jit`
    mirror record.
  - **A statement that scans a CTE (step 6a, implemented and run
    2026-12-05):** a finished CTE is held as one part on each data
    node. Part K is read by the worker that holds fragment K modulo R of
    the statement's routing table (`Dbspj::cte_scan_start`,
    `cteScanHoldsPart`), the rule the first scan of a CTE body already
    uses, so a worker can hold several parts and the NDB API no longer
    keeps one worker per fragment for these statements:
    `PARALLEL_SCANS = 1` is then one worker for them too. A worker reads
    its parts one at a time when the groups go on as rows, and up to its
    share at once when they feed an aggregation.
    - Suspected wrong result that this removes, found by reading and not
      run: with fewer workers than data nodes (a routing table with
      fewer fragments than data nodes) every worker read every part, so
      with more than one worker the groups came once per worker. Test
      `ronsql_cte.ronsql_cte_dd_cte_scan_parts`, cases csp-1 to csp-3.
    - First run of the test (2026-12-05, debug build, 4 data nodes):
      all rows right, including csp-1 to csp-3, but csp-11 counted 8 and
      16 workers (one per fragment) where 1 and 2 were expected. Cause:
      RonSQL did not ask for parallel scans on the scan of a
      single-table CTE body, so a statement whose only scans are such
      bodies (`WITH s AS (... FROM t GROUP BY ...) SELECT ... FROM s`)
      never asked, and `PARALLEL_SCANS` did nothing for it, since step
      1. Fixed in `RonSQLPreparer::execute_join` the same day; the
      scalar MIN/MAX body (an ordered one-row scan) still does not ask.
      After the fix csp-11 records 1 and 2 workers on every topology,
      and the test run passed (reported 2026-12-05).
    - **Several CTEs at the same time (6c, 2026-12-05; the tests were
      reported passed that day).** A worker starts every CTE that depends on no
      other at once, and each body had the worker's whole share, so two
      bodies ran twice the number. The CTEs still run at the same time,
      but a worker now divides its share over the bodies it runs
      (`Dbspj::cteBodyParallelScansShare`), at least one scan each. The
      part is taken each time a scan starts a round of fragments, so a
      body gets more when another has finished. With more bodies than
      the share each runs one scan at a time, so the number is then
      exceeded by design. Cases csp-11 and csp-12 of
      `ronsql_cte_dd_cte_scan_parts` check the rows; the share a body
      gets is not visible to a test, and no timing has been measured.
    - Dropped (6b): another share in the main query for a statement
      that starts with a CTE scan. Its case cannot occur: RonSQL rejects
      a scan below a CTE scan, so such a main query has only key reads
      below the CTE. It belongs with the work that makes that scan
      possible.
  - **E0, the forced levels (run 2026-12-05):** the cluster now runs
    without `NumCPUs=4`, so a data node counts 18 CPUs and its number is
    36, 18, 9 and 4 at levels 0 to 3 (72, 36, 18 and 8 for a statement).
    Q3 without a hint, 1 thread, 30 requests: 19.91 ms at level 1,
    20.16 ms at level 2, 29.10 ms at level 3, four workers each time.
    Levels 1 and 2 are the same for Q3 because a worker cannot scan more
    than the 4 fragments of a table; level 3 gives each worker 2. The
    times do not compare with the earlier ones (41 ms), which had 4 CPUs.
    - The fixed numbers, same runs: 29.09 ms with `PARALLEL_SCANS = 8`
      (the same as level 3, so the check passes), 34.49 ms with 4 (four
      workers, one fragment at a time) and 55.71 ms with 2 (two
      workers).
    - The fragment scans started per statement fall with the share: 407
      with 4 fragments at once, 238 with 2, 154 with 1, and 153 with two
      workers instead of four. A worker divides its batch over the
      fragments it scans at once, so with 4 at once a batch ends when
      one fragment has filled its quarter: about 25 batches per worker
      against 15 and 9. More fragments at once is still faster (20 ms
      against 34 ms), but it pays for it in rounds. Input for the batch
      size work.
  - **E0 again with `NumCPUs=4` (run 2026-12-05):** every forced level
    is the run of its fixed number. Level 1 and `PARALLEL_SCANS = 8`:
    47.15 ms and 48.60 ms, 239 scans started. Level 2 and 4: 57.46 ms
    and 57.82 ms, 154 scans. Level 3 and 2: 81.12 ms and 80.68 ms, two
    workers, 153 scans.
    - **Open: the run without a forced level had a share of 2.** Q3
      without a hint and without a forced level took 46.95 ms with
      244.6 scans started per statement, which is one statement with a
      share of 4 (407 scans) and 29 with a share of 2 (239). I took it
      as a lone client keeping a 4-CPU node above 45 % busy and so
      halving its own number. The E1 runs after it showed no effect of
      the level (reported, output not pasted), so that reading is not
      confirmed; the run came right after the cluster was restarted.
      `DUMP 104007 1` (added 2026-12-05, not yet used) makes THRMAN
      print each change of the level with the CPU usage behind it.
  - **The evaluation runs** (E0 to E5: the level check, one client,
    several clients, fewer workers with a larger share, the function,
    key reads next to the statements) are specified in
    `parallel_scans_eval/README.md`, with the statement files. They
    are being run (2026-12-05); the E0 runs above are the results so
    far.
  - The plan, with the later steps (evaluation, CTEs), was approved on
    2026-12-04.
- **The batch of a scan whose rows stay in the data nodes (plan
  approved 2026-12-05; steps 1 and 2 implemented and first run that
  day).** A worker scans one table at a time, the next table with all
  keys of a batch as ranges, so the rows in a batch decide how many
  times each joined table is scanned.
  - **Before:** the NDB API decides the batch of every scan from its
    own `BatchSize` (384 by default, 990 on the bench cluster), although
    no row of an aggregating statement or a CTE body goes to the API. A
    joined scan also gets only 12 bytes a row, since the API reads no
    column of it.
  - **Step 2, the batch DBSPJ chooses** (`Dbspj::setLocalBatchSizes`,
    run when the tree is built): for the table scans of an aggregating
    main query that send no column to the API, and for every table scan
    in a CTE body. Rows: 990, or what the API sent if more, and at most
    4096 divided by the tables the join scans (decided: the 4096 are a
    budget of the join, so five scanned tables have 819 rows each).
    Bytes: 131072, or what the API sent if more. `DUMP 2652 0` goes
    back to the batch the API sent, `DUMP 2652 1` (the default) turns it
    on again.
  - **With `FRAGS_PER_WORKER`** the API sends the batch times the
    fragments per worker (up to 3960 rows), and the budget now cuts
    that: 1365 rows a table for a join of three scanned tables.
  - **Step 1, the batch statistics** (`DUMP 2651 1`, off with `0`): when
    a request ends, each of its table scans prints one line in the node
    log (`SPJ batch stats`): its batch, the fragment requests and
    continuations sent, its rounds, its rows, and what stopped the
    fragment scans that had more rows (rows, bytes or neither).
  - **Measured, Q3, one client, 3 statements a run (2026-12-05).** Per
    statement: 4 workers, 6030 rows of `customer` in 8 rounds, 29355
    rows of `orders` at 36 bytes a row.

    | Batch of `orders` | Fragments at once | Rounds of `orders` | Rows a round | A round ends on | Fragment requests on `lineitem` | Fragment scans started | Average |
    |---|---|---|---|---|---|---|---|
    | API: 990 rows, 11880 bytes | 1 | 94 | 312 | bytes | 118 | 154 | 60.2 ms |
    | | 2 | 94 | 312 | bytes | 202 | 238 | 49.2 ms |
    | | 4 | 95 | 309 | bytes | 370 | 406 | 43.6 ms |
    | DBSPJ: 990 rows, 131072 bytes | 1 | 33 | 890 | rows | 57 | 93 | 61.2 ms |
    | | 2 | 33 | 890 | rows | 82 | 118 | 49.1 ms |
    | | 4 | 34 | 863 | rows | 133 | 169 | 44.5 ms |

    - **The API's batch ended on bytes, at a third of its rows.** 12
      bytes a row against the 36 of a row of `orders`, so about 330 rows
      a round, the same for every number of fragments at once.
    - **The rounds never depended on the fragments at once.** An earlier
      note here said 9, 15 and 25 batches per worker; that was derived
      from the scan counts and was wrong. The scan counts grow because
      `lineitem` is partitioned as `orders`: the keys of a round go only
      to the fragments of `lineitem` its rows of `orders` came from, so
      a round costs about as many fragment requests on `lineitem` as
      fragments of `orders` are scanned at once.
    - **With DBSPJ's batch the rounds are at their floor.** 8 rounds of
      `customer` with about 3670 rows of `orders` each need 32 rounds at
      990 rows; it takes 33 or 34, also with 4 fragments at once. Step 3
      of the plan (make a round return the batch with several fragments
      at once) has nothing to do and is dropped.
    - **The time did not change.** 2.8 times fewer rounds and 40 to 58 %
      fewer fragment requests, and the averages are within 2 % of each
      other, which is what 3 statements can show. For Q3 the time is in
      the rows (6030 ranges into `orders` and 29355 into `lineitem` per
      statement), not in the rounds. Longer runs and runs with several
      clients are not done.
    - Each line of the statistics adds up: the fragment requests of the
      three tables are the "fragment scans started" of the CLI in all
      six runs.
  - **A scan of a CTE behaves as a table (decided 2026-12-05;
    implemented and first tested that day).** This is the scan whose
    groups go to DBSPJ as the parent rows of the next table: in a CTE
    body, or in an aggregating main query. Two changes:
    - **DBLQH takes real-time breaks** (`Dblqh::cteScanEmitResults`,
      `continueCteScanEmit`). It sent every row of a batch, up to 256
      TRANSID_AI, from the signal that asked for them, which breaks the
      rule that a signal executes for about 10 microseconds. Now it
      estimates the time it has executed and goes on from a CONTINUEB
      when the estimate reaches 10 microseconds: about 23 rows of a few
      words between breaks. For the time of a break the request of the
      batch, its counts and its AttrInfo are in the scan's record. This
      applies to every scan of a CTE that sends rows, also the one to
      the API.
    - **DBSPJ chooses the batch**, by the rule of a table: 990 rows, at
      most 4096 divided by the scanned tables of the join. A scan of a
      CTE whose rows go to the API keeps the API's batch, at most 256.
      A data node older than 26.10.1 has no break and is asked for at
      most 256 (`ndbd_support_cte_scan_rt_break`).
  - **The other loops over the groups of an aggregation break by the
    same estimate (2026-12-05, implemented and first tested that
    day).** They handled a
    fixed 256 groups between two real-time breaks (the finalize passes
    1024, a batch of CTE lookups its 64 keys), whatever the work on a
    group. One estimate now serves all of them (`AGG_LOOP_BREAK_NS` and
    `AggLoopCost` in `DblqhMain.cpp`): a time for each group by what the
    loop does with it, plus 8 ns for each word of the group that is
    copied, and a break at 10 microseconds. The rule that came out of
    the review: a large batch between the nodes, few rows a signal.

    | Loop | A group is | ns a group | Groups a signal, about |
    |---|---|---|---|
    | CTE scan that sends rows (`cteScanEmitResults`) | a row in a signal of its own | 350 | 23 |
    | Result of a main aggregation (`continueJoinAggSend`) | the same | 350 | 23 |
    | A group the filter of a CTE scan rejects | not sent | 120 | 83 |
    | CTE scan that feeds an aggregation (`cteScanAggFeed`) | fed to the other aggregation | 250 | 30 |
    | Batch of CTE lookups (`cteLookupBatchExec`) | a key probed (150) and fed or made a row (250) | 400 | 23 |
    | Merge of the threads' tables (`continueJoinAggMerge`) | merged | 150 | 66 |
    | Redistribution, sender (`continueJoinAggRedistribute`) | packed for its owner node | 150 | 40 |
    | The same, a group that stays on the node | hashed | 80 | 125 |
    | Redistribution, receiver and its queue (`processRedistQueue`) | merged from another node | 200 | 34 |
    | Finalize passes: AVG, LIMIT, COUNT 0 | visited | 100 | 100 |
    | Pages of the redistribution queue freed | a page | 150 | 66 |
    | DBSPJ, rows of a lookup batch's reply (`cte_lookup_batch_runRows`) | a row run as a TRANSID_AI's | 500 | 20 |

    - 350 ns is the maintainer's figure for a row of a CTE scan and 8 ns
      a word the table scan's; the others are estimates set in
      proportion and are not measured. The groups a signal are for a
      group of about 12 words where words count. Debug builds keep
      their 2 groups a signal in the merge and the result send.
    - Three loops had no limit on part of their work and have one now:
      the groups a filter rejects (both CTE scans), the groups that stay
      on the node during redistribution, and the merge, which took up to
      256 groups from each thread's table, one table after the other
      without a break.
    - **Redistribution keeps its requests of 8 kB.** Neither end
      handles a request in one signal:
      - the sender fills a request over several signals. Its open
        requests were in an array of the block shared by all states, so
        each signal had to send what it had; they are now allocated
        with the state (`JoinAggregationState::m_redist_batch_page`)
        and a request is sent when it is full;
      - the receiver merges what its signal has time for, about 34
        groups, and puts the rest of the request in the queue it
        already has for groups that come too early, which a drain
        merges in signals of its own.
      A first version (the same day) instead ended a request at 34
      groups and sent the open requests at each break; that made the
      requests about 2 kB, and was dropped in review.
      A request needs no round trip. The only wait is flow control: the
      sender waits for a CONF once per 128 kB sent to all nodes together
      (`REDIST_MAX_BATCH_BYTES`, raised from 64 kB in the same review),
      and the receiver sends that CONF when the request arrives, before
      it merges.
    - **A batch of CTE lookups is up to 990 keys, where it was 64**
      (`CteLookupBatchReq::MaxKeys`; the 7000 words of a request still
      apply), so the keys a parent batch has for one owner go in one
      request. DBLQH probes about 23 keys a signal and goes on from a
      CONTINUEB; at the first break the request and its sections are
      copied to a buffer of their own. For a lookup in the middle of an
      aggregation chain the rows come back in the reply, and DBSPJ runs
      them 20 a signal, where it ran the whole reply. One thing this
      changes: the 64-key batches of one parent batch went to different
      threads of the owner at the same time; one large batch is probed
      by one thread, a signal at a time.
  - **First test runs of the breaks (2026-12-05, debug build).**
    - `ndb_push_agg.testCteProtocol` failed at ID-1 with a timeout on
      its CTE scan, then passed. The continuation after a break asked
      DBLQH's host record whether the requester had failed; the record
      holds data nodes only and says "down" for an API node, which is
      what a block test is, so the scan was dropped without a reply.
      Both continuations now ask through `Dblqh::cteRequesterDown`,
      which looks only at a requester that is a data node.
    - `ndb_push_agg_dist.testCteCancellation` failed once in its 5153
      case in a run with 8 workers (the query got its 1860, the node
      that should crash on the CANCEL did not, nothing in the node
      logs), then passed 12 times out of 12 with 4 workers. Not
      explained, and not tied to this work by the code or the logs.
  - **What a real-time break costs (measured 2026-12-05).** With the
    limit fixed at 10 microseconds the CTE queries lost time against a
    build one to two days older: Q18 4.11x to 2.92x faster than MySQL
    (about 163 to 229 ms), Q4 2.83x to 2.38x, Q16 7.97x to 7.27x, Q21
    1.8x to 1.74x. The parallel scans level was not the cause (forced to
    0: Q18 219 ms against 226 and 230). `DUMP 2369 <ns>` sets the limit
    at run time; Q18, one client, 15 requests a point:

    | Limit | Q18 average | Breaks a node, estimated |
    |---|---|---|
    | 1 ms | 154.3 ms | 80 |
    | 100 µs | 182.4 ms | 800 |
    | 50 µs | 172.1 ms | 1600 |
    | 25 µs | 185.4 ms | 3200 |
    | 20 µs | 191.0 ms | 4100 |
    | 15 µs | 208.2 ms | 5400 |
    | 10 µs | 234.0 ms | 8100 |

    - **A break costs about 10 microseconds**: 80 ms more for about
      8000 more breaks a node, and the points between lie on that line
      within the spread of a run (about 10 ms; the 100 µs point is above
      the 50 µs one). At a fixed 10 microseconds a loop spends as long
      on its breaks as on its work.
    - Where the 10 microseconds go is not found: in the code a break is
      a CONTINUEB to the own block, one pass of the thread's loop and a
      few lookups on re-entry.
    - The level lines of the same runs show a Q18 request as about
      100 ms at 72 % CPU (the scan of `lineitem`) and then about 100 ms
      at 28 %, one thread: the merge, the redistribution and the CTE
      scan, on the owner's LDM thread.
    - A limit that follows the signals waiting for the thread (100
      microseconds with few waiting) was written in answer to this and
      taken out again on 2026-12-07, never built: the cost was in the
      scheduler, see below. The limit is fixed; `DUMP 2369 <ns>` sets
      it for measuring.
    - **The break count above is my estimate, not a count**, so "10
      microseconds a break" is not measured. The maintainer's figure for
      the switch to another signal is much less than a microsecond,
      which puts the cost in the code of the loops.
    - **Timing under a debug flag (2026-12-07)**:
      `DEBUG_SIGNAL_LOOP_TIME` in `vm/SignalLoopTime.hpp`, compiled in,
      also in a release build. For each loop and thread it counts the
      signals, the loops (groups, keys, rows or pages) and the time by
      the clock, with the loop's own estimate next to it; fits
      `time = a + b * loops` over the signals when their loops differ
      (a: what a signal costs whatever it handles, b: one loop); sorts
      the signals by time; and for each CONTINUEB measures the time from
      the end of the signal that sent it, with the signals the thread
      executed between (by the signal ids of `mt.cpp`). A CONTINUEB
      that was the thread's next signal gives the cost of the switch
      itself. `DUMP 2370` prints the counters of every thread to the
      node log and clears them. Covered: the eleven loops of DBLQH
      (merge, result send, redistribution sender, receiver and queue,
      CTE scan rows and feed, CTE lookup keys, finalize, page free,
      teardown) and the reply rows of a CTE lookup batch in DBSPJ. Not
      covered: the page free loop of `DblqhProxy.cpp`.
    - **Measured 2026-12-07** (release build, Q18, 11 statements a run,
      three fixed limits with `DUMP 2369`; data node 1, node 2 is the
      same within a tenth). Time a loop by the clock, against the
      estimate:

      | Loop | Estimate | Measured a loop | A signal at the "10 µs" limit |
      |---|---|---|---|
      | Merge | 150 ns | 56 to 77 ns | 4.7 µs |
      | Redistribution, sender | 136 to 156 ns | 29 to 44 ns | 2.7 µs |
      | Redistribution, receiver | 272 ns | 27 to 39 ns (full requests) | 3.2 µs |
      | Redistribution, queue | 271 ns | 36 to 56 ns | 1.1 µs |
      | CTE scan, group rejected | 120 ns | 40 to 47 ns | 4.0 µs |

      The estimates are 2 to 8 times too high, so a signal meant to
      execute 10 microseconds executed 1 to 5. A row sent by a CTE scan
      is not measured: Q18 rejects nearly every group.
    - **The time from a signal's end to its CONTINUEB's start, with no
      other signal of the thread between: 10.7 to 12.5 microseconds on
      average, least 1.5 to 2.2, most 28 to 46** (about 37000 such
      CONTINUEBs on node 1 at the 10 µs limit). At that limit a node
      executed about 22 ms a statement in these loops and waited about
      65 ms for its own CONTINUEBs.
    - **Why (read from the code, not measured):** the cluster runs with
      `NumCPUs = 4`, and the automatic thread configuration then makes
      all four block threads receive threads (no LDM thread, no send
      thread; the node log says `recv,recv,recv,recv`). DBLQH executes
      in `mt_receiver_thread_main`, whose loop polls its sockets on
      every pass (`pollReceive`, a system call unless transporters are
      left from the poll before). A thread whose only work is its own
      CONTINUEB makes one pass a signal. The loop of an LDM thread
      (`mt_job_thread_main`) has no system call.
    - Not explained: on one thread of node 1 every CONTINUEB of the
      merge and the CTE scan had exactly one other signal between it and
      its sender.
    - **The fix, in the scheduler (maintainer's design, 2026-12-07): a
      round goes on with the signals the thread sent to itself**
      (`run_own_signals` in `mt.cpp`). A round of
      `run_job_buffers` executes what was in the job buffers when it
      started, so a CONTINUEB waited for the next round, behind the
      flush, the send, the time queues and, in a receive thread, the
      poll. Now a round that has executed what it found reads the
      thread's own job buffer again and goes on, until it has executed
      75 signals, each look counting as 2: a job that sends itself one
      signal a signal gets 25 a round. No look while a job buffer is
      congested. The same limit holds in a receive thread, whose rounds
      otherwise end at 10 signals. A table scan gains too: its break is
      an `ACC_CHECK_SCAN` to its own thread, and the rows it executes
      without a break count as signals of the round
      (`m_extra_signals`). `DUMP 507 <signals>` sets the limit, 0 turns
      it off, for comparing on one build.
    - **Measured with the fix (2026-12-07, one build, `DUMP 507 0`
      against `75`, Q18, 11 statements, the 10 µs limit):** the time
      from a signal's end to its CONTINUEB's start, nothing between,
      went from 10.8 to 12.0 microseconds on average to 0.49 to 0.83
      (merge, redistribution sender, CTE scan) and 0.07 (redistribution
      queue). The least is below the clock's step of 42 ns; the most is
      still 29 to 62 microseconds, the signal in 25 that ends a round.
      The time a loop fell to what it was without breaks (merge 74 to
      61-66 ns, CTE scan 46 to 39 ns). The maintainer reports Q18
      almost 3 times faster. That is more than these loops waited (about
      65 ms a statement on a node, of 234 ms), so the scans of the
      tables gained as well; they are not instrumented.
    - **The estimates are set from the measurements, with a margin for
      other groups** (2026-12-07, in three steps: after Q18, after Q1 to
      Q5 and after Q6 to Q22, about 20 million groups of 8 to 135
      words). Measured, ns a group
      of w words, and the estimate:

      | A group | Measured | Estimate |
      |---|---|---|
      | Merged from another thread's table | 51-116, not by w | 130 |
      | Stays on its node | about 19 (w 9) | 30 + 2 a key word |
      | Packed for another node | about 23 + 4 w | 40 + 5 w |
      | Of another node, merged on arrival | 25 + 2 w | 30 + 3 w |
      | Of another node, merged from the queue | 20-31, to 94 (w 15) | 50 + 3 w |
      | Rejected by a CTE scan's filter | 39-47 | 70 |
      | Fed by a CTE scan, target has groups | 87-160 (w 14-25), 190 (w 132) | 170 + w |
      | Fed by a CTE scan, target has no GROUP BY | 37 (w 8) | 60 + w |
      | Sent as a row by a CTE scan | 200-376 (w 120) | 350 + w |
      | Sent as a row of the result | 40 (w 17), 97 (28), 145 (43) | 20 + 4 w |
      | A page freed | 41-62 (104 pages) | 100 |

      The signals of those statements should then execute 4 to 9
      microseconds, where the first figures (all with 8 ns a word) made
      them execute 1 to 5. That the cheap feed is the one to a target
      without GROUP BY is an inference. Still estimates: a key of a
      lookup batch (150 + 8 a word), its feed (250), a finalize visit
      (100). A debug build breaks after 2 microseconds of the estimate,
      so that the tests take the continuations about as often as
      before.
    - **The signals a receive thread executes before it polls its
      sockets (maintainer, 2026-12-07):** 75 in a
      node without LDM threads, where the receive threads execute
      everything (the test cluster), and 20 in a node with LDM threads,
      where a receive thread assists and should get back to its
      sockets. It was 10 in both. The same limit ends a round that goes
      on with the thread's own signals, so in a node with LDM threads a
      receive thread executes 7 signals of such a job a round, not 25.
      The main thread, whose rounds followed the receive threads' 10,
      ends them at 75 as the other block threads.
      The node log says which limit a node uses (`NDBMT: a receive
      thread executes at most ...`).
    - **These limits cannot be changed in a production binary**
      (maintainer, 2026-12-07). The time a loop
      executes before its break (`DUMP 2369`), the signals of a round
      that goes on with the thread's own signals (`DUMP 507`) and the
      signals a receive thread executes before it polls (`DUMP 103017`,
      which every binary took until now) are constants, or set once
      when the node starts. Only a build with `DEBUG_SIGNAL_LOOP_TIME`
      takes a new value from those DUMP codes; any other build writes
      to the node log that it does not.
    - **State at the commit (2026-12-07):** the scheduler change and
      the first-step estimates were built with the flag and measured as
      above. The final estimates, the receive and main thread limits
      and the restriction of the DUMP codes were built without the flag
      and run on the test cluster by the maintainer ("numbers look
      really good now"); the node log shows the receive threads at 75
      signals. The loop times with the final estimates are not
      measured: that takes a build with the flag. The general NDB
      suites, the restart tests and a node with LDM threads have not
      been run with the scheduler change as far as these notes know.
    - **Found in the Q6 to Q22 run, not changed:**
      - **A CTE lookup batch held about one key**: 294,000 requests for
        317,000 keys on the two nodes, 693 of them continued. A request
        cost 0.5 to 0.7 microseconds in DBLQH and its reply 0.27 in
        DBSPJ. Read from the code, not measured: `cte_lookup_append`
        sends every open buffer whenever the request has 128 or more
        signals outstanding (`MildlyCongestedLimit`), and DBSPJ's
        congestion control holds a request at about that level through
        a large batch, so nearly every key goes alone.
      - With the first-step estimates 5 % of the merge signals took 16
        microseconds or more and 1.3 % took 32 or more.
      - 6 % of the result-send signals took 8 to 32 microseconds with
        no more rows than the others. Not explained.
      - A redistribution request is 8 kB, 120 to 170 groups of these
        statements, so its receiver's signal is 4 to 8 microseconds
        whatever the estimate allows.
  - **Later phase, decided:** a smaller batch when the load is high.
  - Test: `ronsql_cte.ronsql_cte_dd_batch_size` (`body_batch_size.inc`,
    `batch_size_cases.inc`), bs-1 to bs-9, each statement with the
    API's batch and with DBSPJ's; recorded 2026-12-05, mirrors
    generated. Added for the scan of a CTE, recorded the same day
    with their mirrors: bs-10 to bs-12
    (`batch_size_cte_scan_cases.inc`), and
    `ronsql_cte.ronsql_cte_dd_batch_size_break` (debug builds; error
    insert 5165, a break after every group): the same three statements,
    rows to the API over several batches, and a filter that rejects
    most groups. The table below a scanned CTE is read by key in all of
    them: RonSQL refuses a scanned table there, which a fourth case
    showed at its first run (2026-12-05) and was dropped for. For the lookup batch:
    `ronsql_cte.ronsql_cte_dd_cte_batch_break` (debug builds; error
    inserts 5166 and 17544, a break after every key and row) runs the
    five statements of the cap test (`cte_batch_cap_cases.inc`).

### Q4: the CTE starts from the orders of the quarter

Since the semi-join (`semi_join_plan.md`, 2026-12-08) Q4 runs as the
official text and the registry has no rewritten form; this section is
the history of the rewrite. Measured before the semi-join
(2026-12-08, release build, scale factor 0.2, `.bench_ronsql @file 1
200`): the rewrite 13.55 ms (73.8/s), the same query with NOT EXISTS,
which does the work the semi-join does, 8.47 ms (118/s). With the
semi-join, `.bench_tpch all q4` the same evening: the official text
8.20 ms (p95 9.69 ms) on RonSQL, 12.90 ms (p95 13.66 ms) on MySQL, 1.57x
faster; on the same base without the semi-join the rewrite took about
12 ms (MySQL about 23 ms on the rewrite), so the semi-join took 32 % off
Q4 (`semi_join_plan.md` section 9).

Q4's rewritten form changed on 2026-12-02 (`64aeeab151d`). The first one
started its CTE from `lineitem`, because a CTE body could compare two
columns (`l_commitdate < l_receiptdate`) only on its first table: it read
every lineitem (1.2M at scale factor 0.2), about 63 % of them late, and
looked up the order of each late one to drop about 96 % of them by date.
RonSQL took more than ten times MySQL's time. The present form starts
from the orders of the quarter (`idx_orders_orderdate`, about 11.4k) and
compares the two dates on `lineitem`, the child, keyed on `l_orderkey`,
the order MySQL reads the official query in; RonSQL now accepts such a
comparison on any table of a CTE body (`body_filter.inc` Group 10).
Scale factor 0.2, release build, `.bench_tpch all q4 1 3`: RonSQL 24.2 ms,
MySQL 66.5 ms on the same form, 2.7x faster. The join alone outside a CTE
(it counts late lines, not orders) took 49.7 ms on RonSQL and 89.0 ms on
MySQL, one request each through the CLI.

### Q10: the revenue per customer in a CTE, the 20 largest chosen in the data nodes

Q10 has a rewritten form since 2026-12-08 (RONDB-1124). The original
form starts at nation: the seven GROUP BY columns of customer and nation
have to be on the join chain, so it reads every customer (30,000 at
scale factor 0.2) and every order (300,000), and the seven columns
travel to every lineitem read. The rewritten form:

```sql
WITH rev AS (
  SELECT o.o_custkey AS ck,
         SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
  FROM orders AS o
  JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey
  WHERE o.o_orderdate >= DATE '1993-10-01'
    AND o.o_orderdate < DATE '1993-10-01' + INTERVAL '3' MONTH
    AND l.l_returnflag = 'R'
  GROUP BY o.o_custkey
  ORDER BY revenue DESC
  LIMIT 20)
SELECT c.c_custkey, c.c_name, rev.revenue, c.c_acctbal, n.n_name,
       c.c_address, c.c_phone, c.c_comment
FROM rev
JOIN customer AS c ON c.c_custkey = rev.ck
JOIN nation AS n ON n.n_nationkey = c.c_nationkey
ORDER BY rev.revenue DESC;
```

- The CTE starts at the orders of the quarter (`idx_orders_orderdate`,
  about 11.4k) and groups by `o_custkey`, which determines the seven
  columns.
- The revenue is an aggregate over an expression as a CTE output
  (a10204b2d26). Until that existed no query with this revenue could use
  a CTE.
- `ORDER BY revenue DESC LIMIT 20` in the CTE body: the data nodes choose
  the 20 largest groups (`cte_orderby_limit_plan.md`).
- The main query scans the 20 rows and reads customer and nation by
  primary key for each.

It has the official columns, names and order. The rows are the official
ones; which customers come at place 20 on a tie is open in the official
query too.

Scale factor 0.2, one thread, 100 requests, 2026-12-08, the same
statement on both engines:

| Statement | RonSQL | MySQL |
|-----------|--------|-------|
| The rewritten form | 10.59 ms, p95 12.36 ms | 26.36 ms, p95 27.81 ms |
| The original form on 2026-11-30 (the table under "Partitioning of lineitem and partsupp") | 131.0 ms | |

Both engines returned 20 rows. RonSQL takes 40 % of MySQL's time for the
statement. Against the original form it is about 12 times faster if the
131 ms of 2026-11-30 still hold: the original form was not run again on
2026-12-08. The estimate before the run was about 20 ms.

Phases, averages of the 100 requests: 10.30 ms to the first batch (the
CTE is built in it), 0.01 ms for the rest of the drain, 10.40 ms for the
execution in all. Per request DBSPJ sends 40 primary key reads (customer
and nation for the 20 rows), and 60 rows leave the data nodes. MySQL
pushes the join of orders and lineitem and gets 58,003 rows to aggregate
in the server.

The benchmark compared row counts; `.bench_tpch verify q10` compares the
rows. No MTR test had a join inside a CTE body with ORDER BY and LIMIT,
nor a CTE with LIMIT that is scanned with lookups below it. Cases for
both were written and recorded on 2026-12-08:
`ronsql_cte_dd_orderby_limit_cte` obc-22 and obc-23 (Q10 on the suite's
schema, with customer and orders in place of orders and lineitem: the
suite's lineitem has no index on `l_orderkey`).

What the form shows beyond Q10: a table that only gives output columns
to the groups is read after the aggregation. The aggregation runs in a
CTE grouped by the key, and the table is read by that key from the scan
of the CTE. Q15's original form does the same with supplier, where the
rewrite it replaced read supplier once per lineitem row.

### Q11: the join once, the parts filtered in the data nodes

Q11's rewritten form changed on 2026-12-07 (RONDB-1124). The one before
was the original form with the nation first. Its scalar subquery ran
first, as a statement of its own, so the three-table join ran twice, and
its HAVING was applied in the REST server, so every group travelled there
(one per part of a German supplier, 5,972 at scale factor 0.2). The
present form has the join in a CTE and a subquery that reads the CTE:

```sql
WITH stock AS (
  SELECT ps.ps_partkey AS pk, SUM(ps.ps_supplycost * ps.ps_availqty) AS v
  FROM nation AS n
  JOIN supplier AS s ON s.s_nationkey = n.n_nationkey
  JOIN partsupp AS ps ON ps.ps_suppkey = s.s_suppkey
  WHERE n.n_name = 'GERMANY'
  GROUP BY ps.ps_partkey)
SELECT stock.pk, stock.v
FROM stock
WHERE stock.v > (SELECT SUM(v) FROM stock) * 0.0001
ORDER BY stock.v DESC;
```

RonSQL refused it twice before. Two features, both of 2026-12-07, make it
run:

- **An aggregate over an expression as a CTE output** (a10204b2d26). No
  data node change: the data nodes ran such a program already, and only
  the preparer's typing of the CTE output stopped it. The preparer now
  predicts the type the data node gives the expression (BIGINT or DOUBLE,
  signed or not), since a consumer reads the 8 bytes by the declared
  type. MTR family `ronsql_cte_dd_expr_agg`.
- **A WHERE comparison with a scalar subquery that reads a CTE**
  (ae1505dcc79 in the data nodes and the NDB API, 71fa25c010b in RonSQL).
  The subquery becomes a hidden CTE at the end of the WITH list
  (`ronsql_subquery_1` in EXPLAIN). The DBLQH of the DBTC node attaches
  its result to JOIN_AGG_COMPLETE_CONF, DBTC sends it to every DBSPJ
  worker with the signals that start the dependent CTEs and the main
  query, and DBSPJ puts it in front of the group's own columns in the
  filter of the scan of `stock`. Accepted: the first table in FROM is a
  CTE; the subquery is one side of a top-level AND comparison, alone or
  with one numeric constant by `+ - * /`; it reads one CTE and has one
  aggregate and no GROUP BY; one such subquery per statement. Every data
  node must run 26.10.1 or later. MTR family
  `ronsql_cte_dd_subquery_cte`, block test `testCteNdbApiFilter` Test 40.

The comparison is made in doubles, MySQL's in DECIMAL, so a part exactly
at the limit can fall on the other side.

Scale factor 0.2, one thread, 100 requests. The first four rows were
taken before the features existed, to size the gain, the last one on
2026-12-07:

| Statement | RonSQL | MySQL |
|-----------|--------|-------|
| The form before | 5.61 ms | |
| Its scalar subquery alone | 0.9 ms | |
| Its main statement with the limit typed in (5,972 groups to the REST server, 3,415 rows out) | 4.3 ms | |
| A stand-in for the present form: `SUM(ps_availqty)` in the CTE and `stock.v > 4500` (3,389 rows out) | 3.5 ms | |
| The present form (3,415 rows on both engines) | 4.50 ms, p95 5.25 ms | 4.53 ms, p95 4.91 ms |

The present form takes 1.1 ms less than the one before, 20 %, and the
same time as MySQL takes for it. The estimate was 3.8 ms: the stand-in's
time plus 0.3 ms for the pass over the CTE that sums it. It is 1.0 ms
above the stand-in. Three things differ from the stand-in: that pass,
the expression in place of an integer column, and an output that is a
DOUBLE, sorted and printed at scale 2, in place of a BIGINT. How the
1.0 ms splits between them was not measured. The benchmark compared row
counts; `.bench_tpch verify q11` compares the rows.

Phases of the present form, averages of the 100 requests: 1.73 ms to the
first batch (both CTEs are built in it), 1.54 ms for the other batches
(16 batches for the 3,415 rows, four per DBSPJ worker), 0.05 ms to send,
4.36 ms for the execution in all. That leaves 1.0 ms that no phase
names. It lies after the last batch, where the REST server sorts the
3,415 buffered rows and prints them
(`sort_and_print_passthrough_rows`), and before the send, where it
builds the query definition. Q15's original form, which also has a CTE
and a subquery that reads it and returns one row, has 0.03 ms outside
its named phases ("Q15" below): that fits the 1.0 ms here being the work
on the 3,415 rows.

### Q13: the CTE over orders, grouped again without customer

Q13's rewritten form changed on 2026-12-03. The one before LEFT JOINed
customer to the CTE of order counts. That gives the customers without a
counted order (as `c_count` NULL), but it makes one CTE lookup per
customer, each a signal round trip to the owner of the group, and once
the original form ran (RONDB-1167) the rewrite was the slower of the two.
The present rewrite groups the CTE again without customer; the group
`c_count` 0 is missing, and the client adds it as the customer count
(`SELECT COUNT(*) FROM customer`, which RonSQL answers from the row-count
statistic) minus the sum of `custdist`.

Scale factor 0.2 (30,000 customers, 20,000 with a counted order, 300,000
orders), release build, 2026-12-03: steady values of single requests
through the CLI, and the `.bench_tpch` averages for the two forms:

| Statement | RonSQL | MySQL |
|-----------|--------|-------|
| `SELECT SUM(o_custkey) FROM orders` | 38-40 ms | 39-45 ms |
| the same with `WHERE o_comment NOT LIKE '%special%requests%'` | 53-56 ms | 55-57 ms |
| the present rewrite, without its ORDER BY | 65 ms | |
| the rewrite before, customer LEFT JOIN the CTE | 124 ms | 80 ms |
| the original form | 89 ms | 637 ms |

The scan of orders with the NOT LIKE costs the same in both engines, about
54 ms, two thirds of MySQL's best time. The CTE adds about 11 ms (20,000
groups built, merged, redistributed and scanned). The LEFT JOIN of
customer added about 59 ms, about 2 µs per customer: batching the CTE
lookups per owner node ("Reduce Fixed Overhead for Small-Range CTE
Queries" in `next_steps.md`) is what would cut that. The original form
takes about 24 ms more than the present rewrite: it reads orders through
`idx_orders_custkey` per batch of customers and builds 30,000 groups.

Later the same day (`prod_build`, `.bench_tpch all q13`), with the ASCII
fast path of LIKE (d42ea9a989f, `like_ascii_fast_path_plan.md`) and
batched CTE lookups (274c2ff6757, `cte_lookup_batch_plan.md`): the
rewritten form 35.40 ms against MySQL's 57.85 ms (1.63x faster; 42.97 and
66.51 ms before the LIKE fast path), the original form 80.70 ms against
726.78 ms. The rewrite before, customer LEFT JOIN the CTE, now takes about
76 ms (single requests through the CLI): batching took about 40 ms off
its per-customer probes. On a debug build MySQL's pushed join for the
original form hit an assertion in the NDB API (a leaf scan's
correlation ids past 0x7FFF), fixed in DBSPJ by 2efae51fc37.

### Q14: the quotient of two CTEs in one aggregate

Q14's rewritten form changed on 2026-12-08 (RONDB-1124), and its result
is now the official one. The form before returned the two sums as
columns, the first a CASE over the 25 types that start with PROMO, and
the client divided. The present form:

```sql
WITH promo AS (
  SELECT SUM(l.l_extendedprice * (1 - l.l_discount)) AS v
  FROM lineitem AS l
  JOIN part AS p ON p.p_partkey = l.l_partkey
  WHERE l.l_shipdate >= DATE '1995-09-01'
    AND l.l_shipdate < DATE '1995-09-01' + INTERVAL '1' MONTH
    AND p.p_type LIKE 'PROMO%'),
total AS (
  SELECT SUM(l.l_extendedprice * (1 - l.l_discount)) AS v
  FROM lineitem AS l
  WHERE l.l_shipdate >= DATE '1995-09-01'
    AND l.l_shipdate < DATE '1995-09-01' + INTERVAL '1' MONTH)
SELECT MAX(100 * promo.v / total.v) AS promo_revenue
FROM promo, total;
```

- The two sums are CTEs without GROUP BY, which the revenue as a CTE
  output allows (a10204b2d26).
- A SELECT list takes no arithmetic over aggregates, but an aggregate
  takes arithmetic over the columns it reads: `MAX` over the one row of
  `promo` and `total` is their quotient.
- The LIKE is a filter on part in the first CTE, in place of the CASE.
- The lineitems of the month are read twice, the second time without
  part.

The value is computed in doubles, with 100 for 100.00.

Measured by the maintainer on 2026-12-08 (scale factor 0.2): the same
time as the form before. No figures were pasted, so none are recorded
here. `.bench_tpch verify q14` compares the value with MySQL's.

The value is printed as a double with all its digits, where MySQL prints
six decimals: the main query prints every aggregate over an expression
that way (known difference Q-6). No MTR test had arithmetic over two
CTEs without GROUP BY in one aggregate (GREATEST and LEAST over two are
tested). A case was written and recorded on 2026-12-08:
`ronsql_cte_dd_expr_agg` ea-16, compared at four decimals for that
reason.

### Q15: the original form, with revenue0 first in FROM

Q15 has an original form since 2026-12-08 (RONDB-1124). It lacked the
two features of "Q11" above. The second one compares the subquery with
an output of the first table in FROM only, and the official text has
`supplier` first, so the original form turns the comma join around and
is otherwise the official text:

```sql
WITH revenue0 AS (
  SELECT l.l_suppkey AS supplier_no,
         SUM(l.l_extendedprice * (1 - l.l_discount)) AS total_revenue
  FROM lineitem AS l
  WHERE l.l_shipdate >= DATE '1996-01-01'
    AND l.l_shipdate < DATE '1996-01-01' + INTERVAL '3' MONTH
  GROUP BY l.l_suppkey)
SELECT s.s_suppkey, s.s_name, s.s_address, s.s_phone, r.total_revenue
FROM revenue0 AS r
JOIN supplier AS s ON s.s_suppkey = r.supplier_no
WHERE r.total_revenue = (SELECT MAX(r2.total_revenue) FROM revenue0 AS r2)
ORDER BY s.s_suppkey;
```

RonSQL scans `revenue0`, the data nodes compare each supplier's revenue
with the maximum, and `supplier` is read by primary key for the rows
that pass.

Scale factor 0.2, one thread, 100 requests, 2026-12-08. Each statement
ran on both engines, the official text on MySQL only:

| Statement | RonSQL | MySQL |
|-----------|--------|-------|
| The original form | 5.50 ms, p95 7.52 ms | 18.43 ms, p95 18.83 ms |
| The same, a second run | 5.44 ms, p95 7.84 ms | 18.33 ms, p95 18.70 ms |
| The official text (`supplier` first) | | 18.31 ms, p95 19.07 ms |
| The rewrite the registry had before | 20.82 ms, p95 21.98 ms | 62.56 ms, p95 67.35 ms |

Every run returned one row. The original form takes 30 % of the time
MySQL takes for it, and MySQL takes the same time for the official text.
MySQL pushes no join for either (DBSPJ starts no fragment scan). For
RonSQL, DBSPJ starts four fragment scans per request, all range scans,
so lineitem is read through its index on the ship date, and sends one
primary key read. Two rows leave the data nodes: the one of `revenue0`
that passes and its supplier.

Phases of the first run, averages of the 100 requests: 5.20 ms to the
first batch (p95 7.23 ms), 0.08 ms for the rest of the drain, 0.02 ms to
send, 5.33 ms for the execution in all. The second run had the same
split (5.17 ms to the first batch, 5.27 ms in all). The time is the
building of `revenue0`: the maximum over it and the filtered scan are in
the same phase and were not timed apart. RonSQL's times spread more than
MySQL's in both runs (4.2 to 8.3 ms, p95 near 7.7 ms); the runs do not
say why.

The benchmark compared row counts; `.bench_tpch verify q15` compares
the row. The comparison is `=` between doubles. The maximum is taken
over the same doubles that the scan then compares, so the supplier that
has it passes. Two suppliers that tie exactly in MySQL's DECIMAL need
not tie in doubles.

The runs were the first of three things no MTR test had: a join below
the scanned CTE together with the subquery, an alias on the CTE inside
the subquery (`revenue0 AS r2`), and a constant minus a column in
parentheses in an aggregate that is a CTE output. Cases for them were
written and recorded the same day:
`ronsql_cte_dd_subquery_cte` sq-11 (a table read by primary key below
the scanned CTE: one row, 135 rows sorted by a column of that table, and
groups without a row in it), sq-12 (the aliases) and sq-13 (Q15 on the
suite's schema, with an integer in place of the discount so that the
revenue prints as MySQL's), and `ronsql_cte_dd_expr_agg` ea-12 (a
constant minus an INT and a DECIMAL column in parentheses, DECIMAL times
DECIMAL printed at scale 4) and ea-13 (a FLOAT discount, compared).

**The rewrite before, removed from the registry on 2026-12-08.** It had
no CTE: lineitem joined to supplier, grouped by the supplier's columns,
with `ORDER BY total_revenue DESC, s.s_suppkey LIMIT 1`. It stood in
while the original form did not run, and it returned one supplier also
on a tie. It reads `supplier` once per lineitem row of the quarter
(45,643 primary key reads per request), and the REST server fetches
4,000 rows to find the one. 20.52 ms of its 20.65 ms execution is the
time to the first batch. The original form is 3.8 times faster and
exact, so the rewrite had no use left.

### Q17: part and lineitem read once, two CTEs

Q17's rewritten form changed on 2026-12-08 (RONDB-1124), and its result
is now the official one. The form before had the average quantity per
part in a CTE and a main query that grouped by the lineitem key, with
`HAVING MAX(5 * l.l_quantity - part_avg.aq) < 0`: the REST server
applied the HAVING, and the client summed the prices of the rows it got
and divided by 7. It also read part and the lineitems of its parts
twice, once for the CTE and once for the main query. The present form:

```sql
WITH li AS (
  SELECT l.l_partkey AS pk, l.l_orderkey AS ok, l.l_linenumber AS ln,
         SUM(l.l_quantity) AS q,
         SUM(5 * l.l_quantity) AS q5,
         SUM(l.l_extendedprice / 7) AS yearly
  FROM part AS p
  JOIN lineitem AS l ON l.l_partkey = p.p_partkey
  WHERE p.p_brand = 'Brand#23' AND p.p_container = 'MED BOX'
  GROUP BY l.l_partkey, l.l_orderkey, l.l_linenumber),
part_avg AS (
  SELECT li.pk AS pk, AVG(li.q) AS aq
  FROM li
  GROUP BY li.pk)
SELECT SUM(li.yearly) AS avg_yearly
FROM li
JOIN part_avg ON part_avg.pk = li.pk
WHERE li.q5 < part_avg.aq;
```

- `li` reads part and lineitem once and has a row per line of the parts
  (the pattern of Q2's rewrite). Its outputs over expressions are
  aggregates over an expression as a CTE output (a10204b2d26).
- `part_avg` takes the average quantity per part from `li`.
- The main query scans `li`, looks up `part_avg` and sums the lines with
  `li.q5 < part_avg.aq`, which is `l_quantity < 0.2 * avg` with an
  integer. The comparison takes one column on each side, so the factor
  is in the output `q5`. The data nodes make it in the filter of the
  lookup (a comparison between the outputs of two CTEs, "Q2" above), and
  one row leaves them.

The result is `avg_yearly` in doubles: `SUM(price / 7)` for
`SUM(price) / 7.0`, and the test at an exact tie can fall on the other
side, as in the form before.

Scale factor 0.2, one thread, 100 requests, 2026-12-08:

| Statement | RonSQL | MySQL |
|-----------|--------|-------|
| The form before | about 4.9 ms | |
| A first candidate: the form before with its main query as a CTE and the same filtered sum (part read twice) | 5.36 ms, p95 6.77 ms | 819.72 ms |
| Three CTEs, part read once: a third CTE puts `5 * q - avg` into one output, and the main query sums the rows where it is below 0 | 4.10 ms, p95 5.08 ms (3.85 ms, p95 5.05 ms earlier in the day) | 454.86 ms |
| The present form, run beside the form with three CTEs | 3.87 ms, p95 4.73 ms (3.98 ms, p95 5.14 ms in a run of its own) | 447.60 ms |

Each returned one row on both engines.

- **The form before** was not pasted: the maintainer measured the first
  candidate as 10 % slower than it.
- **The first candidate** has the exact result and pays for it with one
  more CTE stage.
- **Reading part once** saves a table scan of part (2.2 ms alone in the
  analysis of Q2) and one pass over the lineitems: with three CTEs DBSPJ
  starts 20 fragment scans per request (4 of part, 16 range scans of
  lineitem) where the first candidate started 40.
- **The third CTE costs about 0.3 ms.** Run beside each other, the form
  with three CTEs took 4.10 ms and the present one 3.87 ms, and the
  maintainer puts the difference at about 0.3 ms on average over his
  runs. The two figures in brackets were taken at other times of the day
  and do not compare with each other or with that pair. The estimate
  before the run was a gain of 0.5 ms.
- A variant with SUM and COUNT in place of the AVG over `li` took about
  the same time as the form with three CTEs (the maintainer's run, no
  figure pasted).
- Either way there is one lookup into `part_avg` per line: a lookup below
  a scanned CTE is not sent in batches
  (`cte_lookup_batch_intermediate_plan.md`).

The benchmark compared row counts; `.bench_tpch verify q17` compares
the value. MTR cases, written and recorded on 2026-12-08:
`ronsql_cte_dd_cte_vs_cte` cc-01 has the present shape on the suite's
schema, `ronsql_cte_dd_expr_agg` ea-14 the AVG over the output of
another CTE, and ea-15 the form with three CTEs (a CTE aggregate over an
expression that reads the outputs of two CTEs).

### Q21: the CTEs restricted to the waiting lines

Q21's rewritten form changed on 2026-12-08. No new feature was needed.
The form before had two CTEs that grouped all of lineitem by order
(`MIN(l_suppkey)` and `MAX(l_suppkey)` over an order's lines, and over
its late lines): two scans of the table and two CTEs with a group per
order, 300,000 each at scale factor 0.2. The main query then looked both
up for the few lines it asks about.

Only the late lines of the nation's suppliers in orders with status F
matter. The present form restricts both CTEs to them through the join
chain and reads the lines of each such order by the order key:

```sql
WITH os AS (
  SELECT l1.l_orderkey AS ok, l1.l_linenumber AS ln, s.s_name AS sname,
         MIN(l2.l_suppkey) AS mn, MAX(l2.l_suppkey) AS mx
  FROM nation AS n
  JOIN supplier AS s ON s.s_nationkey = n.n_nationkey
  JOIN lineitem AS l1 ON l1.l_suppkey = s.s_suppkey
  JOIN orders AS o ON o.o_orderkey = l1.l_orderkey
  JOIN lineitem AS l2 ON l2.l_orderkey = o.o_orderkey
  WHERE n.n_name = 'SAUDI ARABIA'
    AND l1.l_receiptdate > l1.l_commitdate
    AND o.o_orderstatus = 'F'
  GROUP BY l1.l_orderkey, l1.l_linenumber, s.s_name),
ls AS (
  -- the same chain, with AND l2.l_receiptdate > l2.l_commitdate,
  -- grouped by l1.l_orderkey, l1.l_linenumber: lmn, lmx
  ...)
SELECT os.sname AS s_name, COUNT(*) AS numwait
FROM os
JOIN ls ON ls.ok = os.ok AND ls.ln = os.ln
WHERE os.mn <> os.mx
  AND ls.lmn = ls.lmx
GROUP BY os.sname
ORDER BY numwait DESC, s_name
LIMIT 100;
```

(The registry has the statement in full; RonSQL takes no comment.)

- A group is a waiting line: a late line of one of the nation's
  suppliers in an order with status F.
- `os.mn <> os.mx`: the order has a line of another supplier (the
  EXISTS).
- `ls.lmn = ls.lmx`: of the order's late lines all are of one supplier,
  which is the line's own, since that line is late (the NOT EXISTS).

Scale factor 0.2, one thread, 2026-12-08, both forms on the same build:

| Form | RonSQL | Rows |
|------|--------|------|
| Before: two CTEs over all of lineitem | 197.81 ms, p95 241.32 ms | 76 |
| The present form | 102.20 ms, p95 107.36 ms | 76 |

The form before took 480 ms on 2026-11-30, on an older build. The
estimate for the present form was under 100 ms. The benchmark compared
row counts; `.bench_tpch verify q21` compares the rows.

What it shows beyond Q21: a CTE built over a whole table for a main
query that asks about a small part of it can be built for that part,
when the part can be reached by a join chain in the CTE body. It is the
lesson of Q10 and Q15 from the other side.

Both CTEs still run the same chain. Two things would let one pass do:
a CASE in an aggregate that is a CTE output, with the comparison of the
two dates as its condition, so that one CTE holds all four values; or an
index scan below a scanned CTE, so that the second CTE reads the lines
of the first one's orders instead of the chain. RonSQL has neither; the
second is the unfinished data node path of `cte_filter_phase_n1.md`.

### Q22: the NOT EXISTS with dynamic first match

Q22's NOT EXISTS runs as an anti-join on orders through
`idx_orders_custkey` (RONDB-1167). orders is partitioned by `o_orderkey`,
so every customer key goes to all 4 fragments; under load the anti-join
was half of Q22's cluster time. Since 2026-12-09 (`dynamic_first_match_plan.md`,
the "Dynamic First Match" thesis, KTH 2020) DBSPJ sends each batch of
keys to one fragment first and to the others only the keys it did not
match. It is on by default (RDRS `RonSQL.DynamicFirstMatch`);
`DYN_FIRST_MATCH = 0` before the statement turns it off for one query.

Measured 2026-12-09 (release build, scale factor 0.2, `.bench_ronsql
@file`):

| Q22 | 1 thread | 8 threads |
|---|---|---|
| DFM off | 12.13 ms (82/s) | 144.1/s |
| DFM on | 10.36 ms (96/s) | 178.8/s |

The anti-join's cluster time under load fell from 3.46 to 2.11 ms per
query (the statement without its NOT EXISTS takes 3.48 ms). What it
still costs: one NULL row signal per customer without orders, and one
round more per batch.

### Q7 and Q9: the year as a GROUP BY key

`EXTRACT(YEAR FROM date_column)` is a SELECT output and a GROUP BY key
since 2026-12-08 (RONDB-1124). The data nodes group by the year: the
aggregation program names the DATE column and has a word that says the
key is its year, and the data node replaces the date by the year, an
unsigned integer, when it builds the group key of a row
(`NdbAggregator::GroupByExtract`, and `GroupByLinkedExtract` for a
column of a table above the last one of the join, which is the case in
Q7, Q8 and Q9). It follows the SUBSTRING key of RONDB-1167 and has a
version gate of its own (26.10.1, error 4580).

Q7 and Q9 had a column for each year, each a `SUM(CASE ...)` over a
range of the date: two in Q7, seven in Q9. They now have the columns
and rows of the official text:

```sql
-- Q7; FROM and WHERE as before
SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation,
       EXTRACT(YEAR FROM l.l_shipdate) AS l_year,
       SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
FROM nation AS n1 JOIN supplier AS s ... JOIN nation AS n2 ...
WHERE ...
GROUP BY n1.n_name, n2.n_name, l_year
ORDER BY n1.n_name, n2.n_name, l_year;

-- Q9; the official FROM clause and WHERE as before
SELECT n.n_name AS nation,
       EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
       SUM(l.l_extendedprice * (1 - l.l_discount)
           - ps.ps_supplycost * l.l_quantity) AS sum_profit
FROM part AS p, supplier AS s, lineitem AS l, partsupp AS ps,
     orders AS o, nation AS n
WHERE ...
GROUP BY n.n_name, o_year
ORDER BY n.n_name, o_year DESC;
```

(The registry has the statements in full; RonSQL takes no comment.)

Scale factor 0.2, 2026-12-08, the two forms of each query run side by
side on the same build, as the maintainer reported them:

| Query | Before: a column for each year | With the year key | Gain |
|-------|--------------------------------|-------------------|------|
| Q7 | 69.20 ms | 66.03 ms | 4.6% |
| Q9 | 111.15 ms | 106.19 ms | 4.5% |

The gain is small: the join is the same, and what went is one of two
sums in Q7 and six of seven in Q9, computed for the rows that reach the
last table. The result is what changed: the official columns and rows.

Not recorded as run: `.bench_tpch verify q7 q9` on the new forms. The
shapes pass against mysqld on small tables in `ronsql_extract_key`
(ek-17 for Q7, ek-19 for Q9, ek-18 for Q8).

What the key takes and refuses:
- the unit YEAR and a DATE column, in the main query of a statement
  without a WITH clause, as an output with or without an alias and as a
  GROUP BY key by the alias or by the same EXTRACT;
- ORDER BY takes the alias, not the EXTRACT;
- refused, each with a message: another unit, a DATETIME or TIMESTAMP
  column, a query without an aggregate, a CTE body, a subquery, a
  derived table and a query on one. `EXTRACT` in WHERE is parsed and
  not evaluated, as before.

When this was written the official texts of Q7, Q8 and Q9 did not
run: their derived table selects the EXTRACT and an arithmetic
expression without aggregating. Such a derived table is merged since
later the same day, and Q8 and Q9 run as the official text ("Q8 and Q9:
the official text" below). Q7 still has the OR over two tables.

### Q8 and Q19: arithmetic over aggregates in the SELECT list

A SELECT output of the main query can be arithmetic over aggregates and
constants since 2026-12-08 (RONDB-1124): `+ - * /`, unary minus and
parentheses over SUM, MIN, MAX, COUNT, AVG, integers and constants with
a fraction, as in `SUM(a) / SUM(b)`, `100.00 * SUM(a) / COUNT(*)` or
`SUM(x) / 7.0`. The data nodes compute the aggregates as before; the
REST server computes the value of each group from them, with the code
that evaluates HAVING (`ResultPrinter::evaluate_expression_output`).
The data nodes and the NDB API did not change for it.

How the value prints:
- Over integers and DECIMAL columns the arithmetic is exact, and the
  result has the number of decimals MySQL gives it: the larger one for
  + and -, the sum for *, that of the dividend plus 4 for /, at most
  30. It is rounded once, half up, as MySQL rounds it.
  `SUM(decimal(12,2)) / 7.0` prints six decimals and
  `SUM(int) / COUNT(*)` four. `ronsql_select_arith` sa-1 to sa-12
  compare such results with mysqld digit for digit.
- As soon as an operand is a double the result is one and prints as a
  double does. An aggregate over a FLOAT or DOUBLE column is a double,
  and so is an aggregate over an expression or a CASE, where MySQL has
  a DECIMAL (the known difference Q-6). Q8 and Q19 are of this kind.
- A NULL operand and a division by zero give NULL.
- ORDER BY takes the alias of the output and sorts by the printed
  value.

Q8 had one row with four sums, BRAZIL and total for each of the two
years, for the client to divide. With the year of `o_orderdate` as a
GROUP BY key ("Q7 and Q9" above) and the quotient it had the official
columns and rows (this rewrite was removed later the same day, when the
official text ran and was faster; see "Q8 and Q9: the official text"
below):

```sql
SELECT EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
       SUM(CASE WHEN n2.n_name = 'BRAZIL'
                THEN l.l_extendedprice * (1 - l.l_discount) ELSE 0 END)
         / SUM(l.l_extendedprice * (1 - l.l_discount)) AS mkt_share
FROM region AS r JOIN ... JOIN nation AS n2 ...
WHERE ...
GROUP BY o_year
ORDER BY o_year;
```

Q19 had three sums, one for each brand group, for the client to add.
It now adds them: `SUM(CASE ...) + SUM(CASE ...) + SUM(CASE ...) AS
revenue`, with the FROM and WHERE as before. A CASE is still only the
whole argument of an aggregate, so the three stay three aggregates.

The maintainer ran the present forms of Q7, Q8, Q9 and Q19 beside the
forms before on 2026-12-08 (scale factor 0.2): every time was within 5%
of the time before. Q7, Q9 and Q19 were slightly faster and Q8 was not.
Figures are recorded for Q7 and Q9 only ("Q7 and Q9" above). The
features were added for the result, not for the time: all 12 rewrites
now give what the official text gives.

Not recorded as run: `.bench_tpch verify q8 q19` on the present forms.
`mkt_share` and `revenue` print as doubles with all their digits; verify
compares numbers within 1e-4 absolute or 1e-9 relative.

Refused, each with a message unless it is a syntax error: such an
output in a CTE body, in a subquery, in a derived table and in a query
on one; an expression without an aggregate; a column outside an
aggregate; `DIV` and `%`; a MIN or MAX of a string, date or time column
as an operand; the alias of the output in HAVING; a constant with a
fraction inside an aggregate's argument. The refusal of a string or
date operand comes when the first row is printed, not when the
statement is prepared.

Still written another way in the rewrites, though the SELECT list would
now take it: Q14's `MAX(100 * promo.v / total.v)` and Q17's
`SUM(l_extendedprice / 7)`. Their values come from CTE outputs, which
are doubles either way, and neither was measured in the other form.

### Q8 and Q9: the official text

Q8 and Q9 run as the official text since 2026-12-08 (RONDB-1124). Their
FROM clause is a derived table that selects the year of a date and an
arithmetic expression and does not aggregate:

```sql
SELECT profit.nation, profit.o_year, SUM(profit.amount) AS sum_profit
FROM (
  SELECT n.n_name AS nation,
         EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
         l.l_extendedprice * (1 - l.l_discount)
           - ps.ps_supplycost * l.l_quantity AS amount
  FROM part AS p, supplier AS s, lineitem AS l, partsupp AS ps,
       orders AS o, nation AS n
  WHERE ...
) AS profit
GROUP BY profit.nation, profit.o_year
ORDER BY profit.nation, profit.o_year DESC;
```

A derived table that only selects and filters is folded into the query
on it (`RonSQLPreparer::merge_derived_table()`, RONDB-1167). Until now
it could select columns and SUBSTRINGs. It can now also select:
- `EXTRACT(YEAR FROM date_column)`, which becomes an output and a GROUP
  BY key of the query;
- arithmetic over columns, `a * (1 - b) - c * d`. The query on the
  derived table loads such an output in its aggregate functions
  (`SUM(profit.amount)`), and the merge puts the expression there. An
  expression belongs to the aggregate compiler it was built in, so the
  main query gets a new compiler and every aggregate argument is built
  again in it, with the expression in place of the load
  (`rebuild_main_aggregates_for_merge()`). It reaches the arms of a
  CASE, HAVING and arithmetic over aggregates too, which Q8 has:
  `SUM(CASE WHEN all_nations.nation = 'BRAZIL' THEN all_nations.volume
  ELSE 0 END) / SUM(all_nations.volume)`.

After the merge the statement is the query over the tables of the
derived table. The data nodes and the NDB API are not involved.

Scale factor 0.2, one thread, 100 requests, 2026-12-08, as the
maintainer measured them:

| Query | The official text | The rewrite it replaces |
|-------|-------------------|-------------------------|
| Q8 | 9.45 ms (p95 10.70), 2 rows | 88.60 ms, in the run of all queries of the same day |
| Q9 | 104.97 ms (p95 138.17), 175 rows | 106.19 ms |

Q9's official text is its rewrite once the derived table is merged, and
takes the same time. Both rewrites were removed from the registry.

Q8 is nine times faster as the official text, and the reason is the
join order, not the feature. The official FROM clause starts with part,
and RonSQL joins in the order written: part filtered by its type (one
part in 150), its lineitems through `idx_lineitem_partkey_suppkey`,
then supplier, orders, customer, the two nations and region by primary
key, chained below lineitem. The rewrite started at the region and
reached lineitem through the customers of the region and their orders
of the two years, and looked at the part type only after that. By the
TPC-H data rules the region and the two years leave about one lineitem
in 17, the part type one in 150. A rewrite with part first was never
tried; by this measurement it would have been the faster one. What the
feature added is that the official text is accepted, and with it the
order it is written in.

What it shows for the other rewrites: a rewrite that starts from
another table than the official text does deserves a run in the
official order before it is kept.

What the merge takes and refuses:
- an arithmetic output starts with a column (`a * b`, not `2 * a` or
  `(a + b) * c`, which are syntax errors);
- it is used in the argument of an aggregate function of the query, and
  nowhere else: not in its SELECT list, GROUP BY, ORDER BY, WHERE or
  the condition of a CASE;
- an EXTRACT output is used in the SELECT list, GROUP BY and ORDER BY,
  not in WHERE or in an aggregate function;
- GREATEST and LEAST are refused together with an arithmetic output;
- a derived table with aggregate functions, GROUP BY, ORDER BY or LIMIT
  runs as a CTE, as before, and takes neither kind of output;
- arithmetic over columns in any other SELECT list is refused with a
  message (it was a syntax error).

`ronsql_derived_expr` has the cases, dx-12 and dx-13 with the official
texts of Q9 and Q8 on small tables.

Not recorded as run: `.bench_tpch verify q8 q9` on the original forms.

### Join orders of 2026-12-09: Q9 and Q11 faster, Q8 and Q10 tried

RonSQL joins in the order written, so the order is part of the
statement. A pass over the 22 queries on 2026-12-09 (RONDB-1124) looked
for a better one. Two were found and entered, and two were tried and
not entered. Scale factor 0.2, one thread, 100 requests, as the
maintainer measured them that day:

| Query | Form | Time | Before |
|-------|------|------|--------|
| Q9 | rewritten, new: part, partsupp, supplier, nation, lineitem, orders | 54.19 ms (p95 62.88), 175 rows; MySQL 250.04 ms | the official text, 104.97 ms on 2026-12-08 |
| Q11 | original, both joins nation first | 5.72 ms (p95 6.72), 3415 rows; MySQL 7.13 ms | 221.86 ms with partsupp first, 2026-12-08 |
| Q8 | part, partsupp, supplier, nation, lineitem, ...: not entered | 8.40 ms (p95 9.43), 2 rows | the official text, 9.45 ms on 2026-12-08 |
| Q10 | original with orders first: fails | error 874 | 95.06 ms with nation first, 2026-12-08 |

The "before" figures are of the day before and of other data node
builds; no registry form was measured again in the runs of 2026-12-09.

**Q11.** The original form followed the official FROM order, partsupp
first: each of its two joins, the query and its scalar subquery,
scanned the 160,000 rows of partsupp and looked up supplier and nation
for every row. With the nation first each reads 80 suppliers through
`idx_supplier_nationkey` and their partsupp rows through
`idx_partsupp_suppkey`. Nothing but the FROM order changed, and the
form went from 28 times MySQL's time to below it. The rewritten form
(3.92 ms on 2026-12-08) runs the join once and stays.

**Q9.** In the official order the tables after lineitem are four
lookups for every lineitem of a part with "green" in its name. With
partsupp second, supplier and nation are read once for a partsupp row,
and lineitem takes both keys from partsupp through
`idx_lineitem_partkey_suppkey`. That order was refused until
2026-12-09: lineitem is keyed from partsupp, so it stayed beside
supplier and nation in the join tree, and the aggregation on orders
could not read nation. Since that day an index scan joins the chain of
an aggregating join like a lookup does (`star_schema_chain_plan.md`,
Phase 2(a)): lineitem hangs below nation and keeps partsupp as its key
source. The time halves. The official text stays the original form, so
Q9 has a rewrite again, with the rows and columns of the official text.

```sql
SELECT n.n_name AS nation,
       EXTRACT(YEAR FROM o.o_orderdate) AS o_year,
       SUM(l.l_extendedprice * (1 - l.l_discount)
           - ps.ps_supplycost * l.l_quantity) AS sum_profit
FROM part AS p
JOIN partsupp AS ps ON ps.ps_partkey = p.p_partkey
JOIN supplier AS s ON s.s_suppkey = ps.ps_suppkey
JOIN nation AS n ON n.n_nationkey = s.s_nationkey
JOIN lineitem AS l ON l.l_partkey = ps.ps_partkey
                  AND l.l_suppkey = ps.ps_suppkey
JOIN orders AS o ON o.o_orderkey = l.l_orderkey
WHERE p.p_name LIKE '%green%'
GROUP BY n.n_name, o_year
ORDER BY n.n_name, o_year DESC;
```

**Q8, not entered.** The same change of order saves the supplier and
nation lookups of Q8 too, but its part type keeps one part in 150 and
few lineitems are left to save on. 8.40 ms against the 9.45 ms of the
day before is within what two days and two builds differ by, so the
official text stays alone.

**Q10, fails.** With an index scan in the chain, orders, customer,
nation, lineitem is accepted: orders bounded by the quarter through
`idx_orders_orderdate`, customer and nation by primary key, lineitem
last. It fails at run time with error 874, "Too much attrinfo (e.g.
scan filter) for scan in tuple manager". DBTUP refuses a scan with
32768 words of attribute information or more (`ZATTR_BUFFER_SIZE`). As
far as read from the code, and not confirmed by a trace: the seven
GROUP BY columns of customer and nation, about 230 bytes with the
address and the comment, are sent with the lineitem scan once for every
parent row of a batch, and a batch of the orders of a quarter has too
many. The original form, nation first, sends the same columns and runs,
with lineitem below a scan of orders by customer. Q10's original form
stays as it is, and its rewrite, which groups by `o_custkey` alone,
stays the fast one.

What this leaves open: a statement of this shape is accepted and then
fails, where it was refused with a message before. Wide GROUP BY
columns from the tables above a scan that is last are what to avoid
until the scan's batch takes the size of those columns into account.

**Q10, later the same day: it runs, and is the original form.** The
scan's batch now takes the size of those columns into account: the NDB
API gives the scan above a batch whose parameter blocks fit in the
32768 words, and DBSPJ leaves that batch as it is
(`star_schema_chain_plan.md`, "error 874"). The limit itself is
unchanged. Scale factor 0.2, one thread, 100 requests, 20 rows from
both, as the maintainer measured them:

| Q10 form | Build | RonSQL avg | p95 | frags | MySQL avg | p95 |
|----------|-------|-----------|-----|-------|-----------|-----|
| nation first | before the batch limit | 100.06 ms | 116.74 ms | 452.0 | 123.64 ms | 129.47 ms |
| nation first | with the batch limit | 103.99 ms | 109.59 ms | 735.6 | 123.65 ms | 130.70 ms |
| orders first | with the batch limit | 35.54 ms | 38.14 ms | | 124.51 ms | 131.46 ms |
| nation first | and one block a break | 105.33 ms | 114.66 ms | 742.2 | 123.85 ms | 131.82 ms |
| orders first | and one block a break | 36.19 ms | 37.88 ms | 107.0 | 124.23 ms | 131.20 ms |

- Orders first is 2.9 times faster than nation first and 3.5 times
  faster than MySQL: it reads the orders of the quarter through
  `idx_orders_orderdate`, not every customer and every order. It is
  the original form in the registry from this day.
- Nation first pays for the limit: its scan of orders has fewer rows a
  batch, so the statement starts 63% more fragment scans (frags). The
  average rose by 3.9 ms and the p95 fell by 7.2 ms, one run each, so
  the cost in time is small and not established more closely than
  that.
- "One block a break" was a change that is not kept: DBTUP copying the
  program and the parameter block of the current range at a real-time
  break of a scan from DBSPJ, not the whole section. It gave nothing
  that these runs show: 35.54
  and 36.19 ms with orders first, 103.99 and 105.33 ms with nation
  first, one run each, where the requests of one run spread over 33 to
  40 ms. With orders first the statement starts 107 fragment scans:
  about 102 batches of 114 orders, and one request to lineitem for
  each, as lineitem is partitioned by `l_orderkey` like orders. Such a
  request has 114 blocks, about 11,000 words at the real size of the
  columns (estimated from the column sizes, not traced), and copying
  that at a break is a few microseconds.

Not recorded as run: `.bench_tpch verify` on the new forms of Q9 and
Q11, and `go test ./internal/shell -run TestTPCH` on the registry.

### Partitioning of lineitem and partsupp

Decided 2026-11-30: `.load_tpch` partitions `lineitem` by `l_orderkey` and
`partsupp` by `ps_partkey` (`tpchPartitionKeys` in `tpch.go`). The lines of
an order are then in one partition, and `NdbQueryBuilder` prunes a child
index scan whose equality bound covers the partition key
(`appendPrunePattern` in `NdbQueryBuilder.cpp`), so the join from orders to
lineitem sends each order key to one partition instead of all. RonSQL
needed no change.

It started from Q3, which has no rewritten form. Q3 is bound by index
probes, not by rows: 6,030 customer keys into orders and 29,355 order keys
into lineitem, each sent to all 4 partitions, 141,540 probes at about
1.6 µs of data node CPU each (a row read is about 0.4 µs), about 230 of the
312 ms of CPU the statement uses. With lineitem partitioned by
`l_orderkey` Q3 went from 69 ms and 312 ms of data node CPU to 53 ms and
159 ms.

All 25 RonSQL forms, 2026-11-30, release build, scale factor 0.2, 2 data
nodes with 4 partitions per table: a copy of the database with the new
partitioning against a copy with the old one, both filled the same way.
Every form returned the same result on both. Wall time is the median of
10 requests as the client sees them, CPU the mean per request of the data
node threads (`ndbinfo.threadstat`).

| Form | Old | New | Wall | Data node CPU |
|------|-----|-----|------|---------------|
| Q18 rewritten | 208.9 ms | 159.4 ms | −24% | −19% |
| Q3 | 67.7 ms | 51.9 ms | −23% | −50% |
| Q21 rewritten | 571.1 ms | 480.2 ms | −16% | −16% |
| Q10 | 148.2 ms | 131.0 ms | −12% | −14% |
| Q6 | 22.3 ms | 20.0 ms | −10% | −12% |
| Q5 rewritten | 181.4 ms | 166.7 ms | −8% | −15% |
| Q1 original | 215.2 ms | 203.1 ms | −6% | −7% |
| Q12 | 33.4 ms | 32.0 ms | −4% | −7% |

The other forms were within 3% or within their own spread between sweeps
(Q1 rewritten, Q2, Q4, Q5 original, Q7, Q9, Q11, Q13 to Q17, Q19, Q20,
Q22); none lost. Q8 was not measured (it fails, next section). Both tables
were changed in one step, so what partsupp gives is read from the forms
that go from part to partsupp (Q2, Q16, Q20): nothing in wall time at this
scale, 15% less CPU for Q16. Q6 and Q1 original are scans of lineitem
through `idx_lineitem_shipdate` with no join; their gain repeated in three
sweeps and is not explained.

The MySQL server on the same forms (`ndb_join_pushdown_aggregate = OFF`,
3 runs each) was within −14% to +5%, with one exception: Q8 went from 0.64 s
to 4.70 s. Its optimiser chooses another join order on the new layout
(orders first, a range of 90,868 rows on `idx_orders_orderdate`, where it
went through the supplier's nation, supplier, partsupp and part to
lineitem before), also after `ANALYZE TABLE`. With the written order
forced (`--straight`) Q8 takes 326 ms on the old layout and 299 ms on the
new.

By the TPC-H rules (specification revision 3.0.1, clause 1.5.4) a table
may be partitioned by a column of a primary key of clause 1.4.2.2, of a
foreign key of clause 1.4.2.3, or of a date type. `L_ORDERKEY` and
`PS_PARTKEY` are both foreign keys listed there.

Not done, candidates for RonSQL or DBSPJ: with the pruned scans the data
node threads were about 3 of 8 busy during Q3, so more of DBSPJ's rounds
could overlap; orders is still probed in all 4 partitions per customer key
(about 29 ms of the remaining 159 ms of CPU), which takes an ordered index
partitioned by its own key (`o_custkey`), something NDB does not have.

### Q8: a CASE on a column value above 60 bytes

Found 2026-11-30 (release build, scale factor 0.2, database character set
utf8mb4): Q8's rewritten form fails with `Join query failed: Embedded
interpreter error (code 1872)`. It has not run on that cluster; the "yes"
this document had for it came from reading the source. Smallest case:

```sql
SELECT SUM(CASE WHEN n.n_name = 'BRAZIL' THEN 1 ELSE 0 END) AS b FROM nation AS n;
```

Cause. A CASE condition on a column of the last table (the one whose rows
are aggregated) runs as a program of the scan-filter interpreter embedded
in the aggregation program. `AggInterpreter::ProcessRec` and
`JoinAggInterpreter::ProcessRec` (the `kOpEmbeddedInterp` case) call
`Dbtup::interpreterAggEmbedded` with a buffer of 16 words on the stack as
the interpreter's temporary area (`Uint32 local_tmpArea[16]`; the comment
there says the accepted instructions do not use it). They do:
`handleBranchAttrOp`, the column against a constant, reads the column into
that area with `readAttributes`, which refuses a value that does not fit
(`ZTRY_TO_READ_TOO_MUCH_ERROR`, 880). The area holds the attribute header
and 60 bytes. The interpreter returns −1 and `ProcessRec` reports every
negative return as 1872, so the 880 is not seen.

`n_name` is `CHAR(25)`, 100 bytes in utf8mb4. Measured on a scratch table:

| Column | Result |
|--------|--------|
| `CHAR(15)` utf8mb4, 60 bytes | runs |
| `CHAR(16)` utf8mb4, 64 bytes | 1872 |
| `CHAR(60)` latin1 | runs |
| `CHAR(61)` latin1 | 1872 |
| `VARCHAR(100)` latin1, a value of 59 bytes | runs |
| `VARCHAR(100)` latin1, a value of 60 bytes (61 with its length byte) | 1872 |

So a CASE on a VARCHAR column runs until a row with a long value is read.
In the TPC-H schema with utf8mb4 the `CHAR(25)` columns are over the limit
(`n_name`, `r_name`, `p_mfgr`, `s_name`, `l_shipinstruct`); in latin1 they
are 25 bytes and fit. Q8's is the only one of the 25 forms that fails. The
CASE column of Q12 (`o_orderpriority` of the last table, `CHAR(15)`) is
60 bytes, the most that fits.

Not affected: the same comparison in WHERE (the scan filter's temporary
area is `coutBuffer`, `ZATTR_BUFFER_SIZE` words); a CASE atom on a table
above the last one (`n1.n_name` in Q8's chain ran: the value comes with the
linked data and is compared in `cheapMemory`); by reading, not by a run,
the compiled interpreter, whose `evalBranchColForJit` reads the column into
`coutBuffer` "rather than a small stack buffer". `CompiledInterpreter` is
OFF by default and was OFF on that cluster (`ndbinfo.jit` all zero).
`BRANCH_ATTR_EQ_NULL` and `BRANCH_ATTR_NE_NULL` read the column the same
way; RonSQL does not send them in a CASE today.

The limit is the only thing that stops Q8: with `n2.n_nationkey = 2` in
place of `n2.n_name = 'BRAZIL'` the form ran in about 330 ms and returned
the four sums the MySQL server returns for both spellings.

The MySQL server gets the same error when it pushes the aggregation
(`ndb_pushdown_aggregate = ON`, off by default, on in the `ronsqlcrunch`
suite): the two single-table GROUP BY statements of the test below with a
wide column (cw-2 on a `CHAR(16)` of utf8mb4, cw-4 on a nullable
`CHAR(25)`) returned `ERROR 1296: Got error 1872 'Embedded interpreter
error' from NDBCLUSTER`. It sends the same kind of program to the same
interpreter.

Fix (2026-11-30):
`Dbtup::interpreterAggEmbedded` gives the interpreter `coutBuffer` and its
size, and its two callers lose their stack buffer. `coutBuffer` is free
there: it is the temporary area of the scan filter, which has returned
before the aggregation runs on the row; the aggregation reads its own
columns into `m_agg_attr_read_buf` and the row's linked data is in
`cinBuffer`; the compiled path already uses `coutBuffer` from the same
place. Test: `ronsql.ronsql_case_wide_column` (cw-1 to cw-10: the sizes of
the table above, a nullable column, two wide columns in one condition, the
join aggregation, Q8's own condition) and its `ronsql_jit` mirror. Of
the ten statements, RonSQL on the data nodes without the fix returned
mysqld's rows for the two controls (cw-1, cw-10) and 1872 for the other
eight. The tests asked for after the fix were that test and its mirror,
`ronsql_mirror_check`, `cte_scan_row_ids` in its three suites and the
`ndb_push_agg` and `ndb_push_agg_jit` suites; the maintainer reported on
2026-11-30 that all tests passed. Q8's form itself (`.bench_tpch verify
q8`) is not recorded as run.

Found on the way and fixed the same day: mysqld stopped with SIGSEGV in
`emit_case_aggregation`
(`ha_ndbcluster_push_agg.cc`) on cw-10 when
`ndb_join_pushdown_aggregate` is ON:

```sql
SELECT t.g, SUM(CASE WHEN t.c25 = 'BRAZIL' THEN x.w ELSE 0 END) AS w_eq
FROM cw AS t JOIN cw_drv AS x ON x.pk = t.id GROUP BY t.g;
```

For a pushed join, `is_pushable_case_expr(arg, nullptr)` accepts a CASE
condition on a column of any table of the join, and
`emit_case_aggregation` then looks the column up by its field index in the
last table (`leaf_ndb_tab->getColumn(...)` in `searched_comparison_words`
and `emit_searched_comparison_branch`). `c25` is field 5 of `cw`, the last
table `cw_drv` has five columns, so the lookup returns no column and its
length is read through a null pointer. With a last table that has a column
at that index the program compares that column instead: another result
with no error. That is read from the code; it was not run before the fix.
The `ronsql` suite leaves the variable OFF, so the test above does not
reach it.

The conditions of a CASE run in the embedded interpreter on the row of the
last table, so a condition on a column of a table above cannot be emitted
as it is (RonSQL compares the linked value for that:
`READ_LINKED_TO_MEM` and `BRANCH_MEM_OP_ARG`). The fix refuses it:
`emit_case_aggregation` checks first that every condition column is one of
the last table (`case_conditions_on_leaf_table`) and otherwise gives up
the program, and the MySQL server evaluates the aggregates. Nothing that
gave a right result is lost by that. Pushing such a CASE with a linked
comparison is the feature this leaves open.

The same lookup counted the words of a THEN or ELSE arm that loads a
column of a table above (`count_expr_words`): by the type of the last
table's column with that field index, one word off when only one of the
two is a DECIMAL, and with it the skip offsets of the arms after it. The
arm is now counted by the column of the field's own table
(`agg_field_column`). Also read from the code, not run before the fix.

Test: `ndb_push_agg.ndb_push_agg_case_parent_cond` (P1 to P11) with its
`ndb_push_agg_jit` twin. Each statement runs with the variable OFF and ON
and must return the same rows (`include/push_join_agg_compare.inc`, the
twin for a pushed join of the suite's `push_agg_compare.inc`); the result
records whether EXPLAIN shows the aggregation as pushed: 1 for the control
and for the arm-count case (P8), 0 for the nine CASEs that are now
refused. The maintainer reported on 2026-11-30, after building with the
fix, that all tests passed.

### Indexes

`.bench_tpch indexes` creates what the RonSQL forms use beyond the
`.load_tpch` DDL. RonSQL joins a table only through its primary key, a
unique key or an ordered-index prefix, so the first three are needed
("No suitable index for join columns" without them); the last one only
turns a filter into an index bound.

`orders(o_custkey, o_orderdate)` is outside the TPC-H rules and is created
only by `.bench_tpch indexes --outside`, to show what such an index gives
(decided 2026-12-03; from 2026-11-30 `.bench_tpch indexes` created it as
an optional index). Clause 1.5.7 of the specification (revision 3.0.1) lets an index
reference "one and only one" of: a primary key of clause 1.4.2.2, a
foreign key of clause 1.4.2.3, a column of a date type; this one has a
foreign key and a date column. That is a reading of the text, an auditor
decides for a published result. The four indexes below, and the indexes
of the `.load_tpch` DDL, are each one listed key (`(l_partkey, l_suppkey)`
is the compound foreign key to partsupp) or one date column. An index
`lineitem(l_orderkey, l_shipdate)` was tried for Q3 (69 ms to 66 ms) and
is outside the rules the same way; it was not added.

Q3, Q5, Q8 and Q10 join orders from customer. By the rules they go through
`idx_orders_custkey`, read every order of each customer and filter the
order date on the rows; with the index above the date was an index bound
and only the orders inside the range were read. The share of a customer's
orders inside the range is 49 % for Q3, 30 % for Q8, 15 % for Q5 and 4 %
for Q10, so Q10 loses the most.

- **A database that has the index** (one that ran `.bench_tpch indexes`
  before 2026-12-03, or `.bench_tpch indexes --outside`) runs the four
  queries through it. A run warns about it and prints the DROP statement
  (`tpchWarnIndexesOutsideRules`, list `tpchIndexesOutsideRules`); it
  drops nothing itself.
- **Timings in this document:** on 2026-12-03 Q3 took 52.6 ms with the
  index (its EXPLAIN showed the index and the date as a bound), close to
  the 51.9 ms of 2026-11-30 above, and 55.5 ms after the index was
  dropped ("Q3" above). It is not recorded which earlier timings of the
  four queries had it.

| Index | For |
|-------|-----|
| `lineitem(l_partkey, l_suppkey)` | lineitem from part (Q9, Q17, Q19, Q20) |
| `partsupp(ps_suppkey)` | partsupp from supplier (Q11, both forms) |
| `nation(n_regionkey)` | nation from region (Q5 rewritten, Q8) |
| `lineitem(l_receiptdate)` | Q12's receipt-date range instead of a scan of lineitem |

The official Q17 needs `lineitem(l_partkey, ...)` on the MySQL server too,
or its correlated subquery scans lineitem per outer row.

### Shapes no MTR test covers

The forms rely on these; `verify` settles each. A wrong result here shows
as a difference from MySQL, not as an error:

- a real table keyed from two tables above it (Q8; MTR has it for a
  CTE child, gc-17 / gc-20);
- lookups chained for the aggregation below an index-scan child of the
  root (Q9: part, lineitem through `idx_lineitem_partkey_suppkey`, then
  four lookups; `ronsql_cte_dd_star_agg` sa-2 chains below the root);
- the official Q13 and Q22 with qualified names (`ronsql_on_condition`
  oc-1 and `ronsql_not_exists_join` ne-1 run them unqualified, Q13 with
  a column list on the alias);
- a CASE condition on a CHAR column of a table above the last one, with
  atoms on two tables (Q19);
- a WHERE comparison of two tables more than one level apart (Q5, Q7);
- a join inside a scalar subquery (Q11);
- a CTE body that reads one table twice, the second time by a scan
  below a lookup below a scan (Q21 rewritten, run on 2026-12-08 with the
  row count of the form before; none found by a text scan for a second
  alias of lineitem);
- a CTE of about 1.5M groups at SF 1 (Q18; `ronsql_large` proves 100k).

## Known risks / scaling notes

- **High-cardinality CTE group keys**: `tpch_q2` groups by `ps_partkey`
  (200k × SF groups) and the per-customer CTEs produce 150k × SF groups at
  SF=1. The `ronsql_large` regression net proves 20k groups; the D6 DBSPJ
  assert (high-cardinality CTE, not yet fixed) may bite at larger SF. Start
  at SF=1; treat crashes at higher SF as kernel findings, not benchmark bugs.
- **`offline_fs_join_body`** is deliberately exploratory (see table above).
- The REST timeout for benchmark clients defaults to 120s (300s for debug
  builds, injected at build time); very large SFs may still need more for
  the coldest full-scan queries. MySQL-side queries have no client timeout.
- MySQL executes the CTE rewrites with its own plans (indexes above help);
  differences in result *values* between `.bench_ronsql X` and
  `.bench_sql X` indicate a correctness bug and take priority over any
  latency comparison.

## Phase timing (x-ronsql-phases)

**Implemented** (RonSQL-side; see `test_benchmark_extension_plan.md` Phase
B2/B3). When RDRS is built with `RONSQL_PHASE_STATS` (default on, kill
switch in `RonSQLPerf.hpp`), a successful `/ronsql` response carries an
`x-ronsql-phases` header with per-request phase timings in µs, captured
at the pre-existing PERF_TS boundaries via a `RonSQLPhaseStats` sink on
`RonSQLExecParams`.

**Opt-in (since 2026-09-30).** The header is returned only when the
request carries an `x-ronsql-phases` request header with a value other
than `0` or `false` (convention: `x-ronsql-phases: 1`).  Without it RDRS
leaves the sink NULL (`ronsql_phases_requested()` in `ronsql_ctrl.cpp`),
so no timings are captured and no header is sent — the same null test
per phase boundary ronsql_cli pays.  Previously every successful
response carried it, which was overkill for production clients.

```
parse=…,analyze=…,load=…,plan=…,compile=…,prepare=…,subquery=…,
ndbprep=…,send=…,firstbatch=…,drain=…,print=…,execute=…,rows=…,
attempts=…,fetched=…,queue=…,loop=…,worker=…,close=…
```

- `parse/analyze/load/plan/compile` split the RonSQLPreparer constructor
  (`prepare` = its total, captured in ronsql_op); `load` isolates NDB
  dictionary access (schema-cache effectiveness).
- `ndbprep` = NdbQueryBuilder::prepare (join/CTE) or scan-op definition
  (single-table); `send` = trans->execute; `firstbatch` = wait for the
  first result row — the closest API-side proxy for data-node execution
  incl. CTE materialization; `drain` = remaining rows; `rows` = drained
  row count. On the single-table path the NDB API fuses send+drain
  inside DoAggregation, reported as `firstbatch` (send/drain stay 0).
- `print` = ResultPrinter formatting; `execute` = execute() total.
- Retry semantics: **last attempt wins**; `attempts` counts ronsql_op
  attempts (1 = no retry).
- `fetched` = rows the NDB API received (`Ndb::ReadRowCount` delta,
  `m3_run6_plan.md` C3); `queue` = µs waiting for a RonSQL worker,
  `loop` = receiving REST thread, `worker` = RonSQL worker that ran it
  (0 = IO loop; `m3_run6_plan.md` B2); `close` = µs closing the scans,
  the pushed query and the transaction (part of `execute`; an early
  scan close waits for the data nodes).

`.bench_ronsql` asks for the header on every request (`PostWithHeader`
sends `x-ronsql-phases: 1`), reads it and prints a per-phase
avg/p95/p99/max table after the end-to-end results (plus the warmup's
raw values); end-to-end latency minus `prepare`+`execute` approximates
RDRS/HTTP overhead. `fs_floor` is the fixed-cost floor to compare
against. Header format and the opt-in (no header without the request
header, or with `0` / `false`) are pinned by
`mysql-test/suite/ronsql/t/ronsql_phase_stats.test`; the header is parsed
by `ronsql_bench.go` (`phaseSamples.Record`).  Any other client that reads
it (MTR includes, `fsq/exec`, scripts) must send the request header.

### Next step: data-node-side phase counters

Still open: correlate with existing counters (`m_rows_examined`,
ScanFragConf `rowsExamined`) and add DBSPJ/DBLQH timing around
CTE_SCAN/CTE_LOOKUP materialization, JOIN_AGG_COMPLETE merge, and
redistribution, exposed via ndbinfo or DUMP. The API-side `firstbatch`
value bounds the total data-node time but cannot attribute it to
kernel phases.
