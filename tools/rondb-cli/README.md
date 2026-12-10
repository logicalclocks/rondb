# rondb-cli

MySQL queries, REST API calls, RonSQL queries
and Rondis commands, all in one database.

```
rondb> SET user:123 '{"name":"Alice","age":30}'
OK (0.8ms)

rondb> SELECT * FROM redis_0.string_keys WHERE redis_key LIKE 'user:%'
┌───────────┬─────────────────────────────┐
│ redis_key │ value                       │
├───────────┼─────────────────────────────┤
│ user:123  │ {"name":"Alice","age":30}   │
└───────────┴─────────────────────────────┘
1 row (1.2ms)

rondb> RONSQL SELECT COUNT(*) FROM string_keys
{"data":{"columns":["COUNT(*)"],"rows":[[1]]}}
(2.1ms)
```

## What is this?

rondb-cli is a unified command-line interface for RonDB that lets you:

- Run **Rondis commands** (GET, SET, INCR, etc.) - Redis protocol on RonDB
- Execute **SQL queries** (SELECT, INSERT, CREATE TABLE, etc.)
- Run **RonSQL queries** via REST API - high-performance SQL without MySQL overhead
- Use **REST API** for pk-read and batch operations
- Query Rondis data with SQL (the magic)

All in one shell. No context switching.

## Installation

### Build from source

```bash
cd tools/rondb-cli
go build -o rondb .
```

### Install globally

```bash
sudo cp rondb /usr/local/bin/
```

### Run

```bash
rondb              # Start interactive shell
rondb status       # Check connection to RonDB
rondb version      # Show version
```

## Quick Start

### 1. Start RonDB

```bash
./scripts/start-rondb.sh
```

This clones [rondb-docker](https://github.com/logicalclocks/rondb-docker) and starts a local cluster with:
- MySQL on port 3306
- Rondis (Redis protocol) on port 6379
- REST API on port 4406

To stop and clean up:

```bash
./scripts/cleanup-rondb.sh        # Stop containers, remove volumes
./scripts/cleanup-rondb.sh --all  # Also remove cloned rondb-docker repo
```

### 2. Connect

```bash
rondb
```

You'll see:
```
RonDB CLI - MySQL queries, REST API calls, RonSQL queries
and Rondis commands, all in one database.
Type .help for commands, Tab for autocomplete

[OK] Connected to RonDB 25.10

rondb>
```

### 3. Try the demo

```
rondb> .demo
```

This runs a quick demo showing Rondis writes, reads, and SQL queries with timing.

### 4. Play

Rondis commands work directly:
```
rondb> SET hello world
OK (0.5ms)

rondb> GET hello
"world" (0.3ms)
```

SQL queries work directly:
```
rondb> SELECT * FROM redis_0.string_keys
┌───────────┬───────┐
│ redis_key │ value │
├───────────┼───────┤
│ hello     │ world │
└───────────┴───────┘
1 row (1.1ms)
```

## Configuration

### Connection

| Flag | Env Variable | Default | Description |
|------|--------------|---------|-------------|
| `--host` | `RONDB_HOST` | localhost | RonDB host |
| `--rondis-port` | `RONDB_RONDIS_PORT` | 6379 | Rondis port |
| `--rondis-db` | - | 0 | Rondis database (the shell sends `SELECT` to MySQL) |
| `--mysql-port` | `RONDB_MYSQL_PORT` | 3306 | MySQL port |
| `--rest-port` | `RONDB_REST_PORT` | 4406 | REST API port (RDRS2) |
| `--tls` | - | false | Enable TLS for MySQL and the REST API (Rondis has no TLS listener, so add `--no-rondis`) |
| `--tls-ca` | - | (none) | CA file (PEM) to verify server certificates; without it, server certificates are not verified |

### Authentication

| Env Variable | Default | Description |
|--------------|---------|-------------|
| `RONDB_MYSQL_USER` | root | MySQL username |
| `RONDB_MYSQL_PASSWORD` | (empty) | MySQL password |

### Examples

```bash
# Connect to remote cluster
RONDB_HOST=db.example.com \
RONDB_MYSQL_USER=admin \
RONDB_MYSQL_PASSWORD=secret \
rondb

# Connect with TLS (MySQL and REST API; Rondis has no TLS listener)
rondb --host db.example.com --tls --no-rondis

# Connect with TLS and verify the server certificates against a CA
rondb --host db.example.com --tls --tls-ca ca.pem --no-rondis
```

## Commands

### Interactive Shell

Once connected, you have multiple command types:

**Rondis commands** (Redis protocol):
```
SET key value
GET key
DEL key
MGET key1 key2
INCR counter
HSET hash field value
HGET hash field
KEYS pattern
```

`SELECT` is routed to MySQL, so the Redis `SELECT` command cannot choose a
Rondis database from the shell; start rondb with `--rondis-db N` instead.

**SQL queries** - standard MySQL syntax:
```
SELECT * FROM table
INSERT INTO table VALUES (...)
CREATE TABLE ...
SHOW TABLES
DESCRIBE table
USE database
```

**MYSQL prefix** - explicit MySQL routing:
```
MYSQL SELECT * FROM table
```

**RonSQL queries** - high-performance SQL via REST API:
```
RONSQL SELECT * FROM table
RONSQL EXPLAIN SELECT * FROM table
RONSQL SET DATABASE mydb
```

**REST API** - pk-read and batch operations:
```
READ db.table col1, col2 FILTER pk_col=value
BATCH db.table: col1, col2 READ FILTER pk=1; READ FILTER pk=2;
```

**Internal commands** - dot prefix:
```
.browse              Open database browser (TUI)
.demo                Run a quick demo (write, read, query)
.tables              List all tables
.help                Show syntax help
.help bench [topic]  The benchmarks; with a topic, the help page on one of them
.help internal       Show benchmark commands
.debug [0|1]         Toggle debug mode
.client [N]          Show/set client ID for benchmarks
.ronsql_database [db]     Show/set RonSQL database
.ronsql_format [format]   Show/set RonSQL output (JSON, JSON_ASCII, TEXT, TEXT_NOHEADER)
quit, exit, q        Exit the shell
```

### CLI Commands

```bash
rondb              # Start interactive shell
rondb status       # Check RonDB connectivity
rondb version      # Print version
rondb --help       # Show usage
```

### Hopsworks golden-query verification (A6)

The permanent RonDB-side runner consumes the committed JSON corpus produced by
the Java `HopsworksGoldenDump` utility in the Hopsworks tree. Java/Maven is not
needed to run it. This is separate from `.fs_verify --vectors`: it executes
captured Java `queryOnline` SQL, compares the reconstructed Go MySQL query with
that reference, and compares Go RonSQL vectors with the captured MySQL result.

Use a disposable RonDB cluster with MySQL and RDRS pointing at the same data.
The MySQL account needs CREATE/DROP DATABASE, CREATE TABLE, INSERT and SELECT
permissions; RDRS must be authorized to query the fixture databases. Known
engine defects can still cause errors or crashes; an all-green run is not
assumed.

The runner creates and drops the captured `golden_<featurestore-id>_fs`
databases, one fixture at a time. Existing databases are refused, never reused
or removed. Do not run golden jobs concurrently against the same cluster or
modify their databases while a job is running. It loads its own small,
versioned data set; do not use `.fs_load` for this mode.

From `tools/rondb-cli`, after building `rondb`:

```bash
# Start with one serving fixture. Adjust hosts, ports and authentication.
./rondb --host localhost --mysql-port 3306 --rdrs-port 4406 --no-rondis \
  -e ".fs_verify --golden internal/fsq/testdata/hopsworks_golden --fixture aggregate_single --json /tmp/a6-single-001.json"

# Run the complete corpus, using a different new report filename.
./rondb --host localhost --mysql-port 3306 --rdrs-port 4406 --no-rondis \
  -e ".fs_verify --golden internal/fsq/testdata/hopsworks_golden --json /tmp/a6-corpus-001.json --quiet"
```

Use `--mysql-host` and `--rdrs-host` for separate endpoints,
`RONDB_MYSQL_USER` / `RONDB_MYSQL_PASSWORD` for MySQL credentials and
`RONDB_RDRS_API_KEY` for RDRS authentication. TLS uses the normal CLI flags
`--tls` or `--rdrs-tls`, plus `--tls-ca` to verify server certificates. Do not
disable MySQL or RDRS for a full comparison.

Golden-mode options (inside the `-e` command):

- `--golden DIR --json NEW_FILE` are required. The entire corpus manifest,
  file inventory and hashes are checked even when selecting one fixture.
  The report's parent directory must already exist. Existing report files
  and paths inside the corpus (including directory symlink aliases) are refused.
- `--fixture NAME` selects the exact fixture name, without `.json`.
- `--timeout 30s` bounds connection/probe operations and each query; it is
  not a whole-run deadline. `--cleanup-timeout 125s` gives cleanup a separate
  deadline, including after cancellation. Fixture setup and cleanup run DDL,
  which can wait out NDB's 120 s schema distribution timeout, so both always
  get at least 125 s regardless of these options.
- `--tolerance 1e-9` controls floating-point comparison tolerance.
- `--allow-reject` permits unexpected clean SQL rejections, reported
  separately. It never accepts malformed JSON, transport errors or mismatches.
- `--quiet` suppresses successful details, not failures or the summary.
  Vector-mode options such as `--db`, `--seed`, `--count` and `--threads`
  are not accepted; captured database names, deterministic keys and the
  fixed data clock are used.

The JSON report records selected fixtures and Java provenance, data version
and UTC reference time, bound SQL and query outcomes, both comparisons,
and setup/cleanup errors. After a started run it is written even when checks
fail; input/configuration failures before execution may produce no report.
An interrupted process or write failure can leave an empty or partial report;
use a new filename on retry.

Read `SUMMARY golden` as coverage counts, not a requirements certificate:
MySQL passes, RonSQL passes, rejections and untested requests are separate.
Definition/gate fixtures and empty statement sets run no SQL. DTOs without
RonSQL templates still compare both MySQL queries and report RonSQL UNTESTED.
A fixture can therefore pass without establishing RonSQL support.
Collect templates recognize the narrow existing F0 rejection; snowflake_binary
DTO 1 recognizes the observed F7 type-17 pass-through rejection. LEFT
missing-versus-NULL equivalence applies only to all-LEFT descendant subtrees.
Other failures remain errors. A failing or stopped/incomplete corpus run
returns nonzero with `-e`; a classification-only run may return zero but
explicitly reports no successful SQL comparisons.

On Ctrl-C/SIGTERM, the runner attempts bounded cleanup. Setup uncertainty,
connection-close failures or cleanup failures stop further fixtures.
Inspect `errors` and `remainingDatabases` in the report before retrying.
A failed CREATE may have succeeded on the server without acknowledgement;
that database is not claimed and may not appear in `remainingDatabases`.
Inspect the named database manually; never delete databases by a broad prefix.
Forced termination cannot guarantee cleanup.

A6 does not execute `queryOnlineScan` or the Hopsworks pk-read fallback and
does not establish E8 requirements acceptance. The first full user-run corpus
regression passed on 2026-09-10. The user also confirmed the Go unit tests
and single/repeated A6 MTR runs passed. For results and remaining coverage, see
[the E4 plan](../../storage/ndb/claude_files/fs_ronsql/phase_e4.md#7-a6-implementation-and-user-verification)
and [the deferred-work list](../../mysql-test/suite/ronsql_fs/findings/BUGS_TODO.md).

### Benchmarks

rondb-cli includes built-in benchmarks for Rondis, SQL, and REST API (RDRS). `.help bench` lists the benchmarks, and `.help bench <topic>` (`rondis`, `sql`, `rdrs`, `ronsql`, `tpch`, `fanout`, `fs`, `phases`, `cluster`) is a one-page guide to each. Use `.help internal` to see all benchmark commands.

```
# Rondis benchmarks
.load_rondis [T] [N] [R]         Load test data (T threads, N ops, R rows/op)
.bench_rondis [T] [N] [R]        Read benchmark
.bench_rondis_cont [T] [N] [R] [W] [S]  Continuous benchmark (W% writes, S seconds)
.del_rondis [T] [N] [R]          Delete test data

# SQL benchmarks
.load_sql [T] [N] [R]            Load test data into SQL table
.bench_sql [T] [N] [R]           Read benchmark via SQL
.bench_sql_cont [T] [N] [R] [W] [S]    Continuous benchmark
.del_sql [T] [N] [R]             Delete test data
.drop_sql                        Drop the test table

# RDRS (REST API) benchmarks
.bench_rdrs [T] [N] [R]          Batch pk-read benchmark
.bench_rdrs_cont [T] [N] [R] [S] Continuous benchmark

# RonSQL benchmarks (pushdown aggregation / CTE queries over TPC-H data)
.load_tpch [SF] [T] [B]          Load TPC-H data (SF=scale factor)
.load_tpch ... --fanout Z        ... with lineitem and partsupp as fanout tables (Z partitions per key)
.load_tpch ... --engine innodb   ... as InnoDB tables, loaded through the MySQL server (.drop_tpch first)
.bench_ronsql                    List available RonSQL benchmark queries
.bench_ronsql <name> [T] [N]     Run a named query benchmark (default 1 thread x 10 requests)
.bench_ronsql all [T] [N]        Run all RonSQL benchmark queries sequentially
.bench_ronsql @<file> [T] [N] [db]  Run the statement of a file the same way (database tpch unless named)

# TPC-H, all 22 queries, on RonSQL and the MySQL server
.bench_tpch                      List the queries: which run as they are, which run rewritten
.bench_tpch missing              RonSQL features the official queries need
.bench_tpch show <qN>            Print the official, original and rewritten SQL of a query
.bench_tpch indexes              Create the secondary indexes the RonSQL forms use
.bench_tpch indexes --outside    ... and the indexes that help a query but that the TPC-H rules do not allow
.bench_tpch verify [qN ...]      Run each form once on both engines and compare the results
.bench_tpch @<file> [T] [N]      Run the one statement of a file as a form is run (a rewrite to try)
.bench_tpch original [qN ...] [T] [N]   Phase 1: the queries RonSQL runs in their original form
.bench_tpch rewritten [qN ...] [T] [N]  Phase 2: the rewritten queries
.bench_tpch all [qN ...] [T] [N] [engine]  Both phases (engine: both | ronsql | mysql; default 1 thread x 3 requests)
.bench_tpch official [qN ...] [T] [N]   The official formulations on the MySQL server
.bench_tpch skew [layout ...] [query ...] [T] [N] [engine]  One nation's customers per layout (fanout gain)
```

`qN` names the queries to run (`q4`, `q4 q18` or `q4,q18`); every query runs
when none is named. In a run the `q` is required, since a bare number is the
thread or request count. `--show` on `check`, `verify` or a run prints the SQL
of each statement; without it only the query and form are named.
`--straight` on `verify`, a run or `explain <qN> [form] mysql` makes the MySQL
server join in the order of the statement (`SELECT STRAIGHT_JOIN` in every
SELECT), as RonSQL does, instead of the order its optimizer picks.
The MySQL sessions of `.bench_tpch` run with `ndb_join_pushdown_aggregate = OFF`:
the MySQL server aggregates the rows of a pushed join itself, as it always
has, whatever the server is configured with. `--join-pushdown-aggregate` (same
commands as `--straight`) runs them with `ON`, so that the data nodes aggregate.

The RonSQL benchmarks include Feature-Store-style queries (`fs_*`: CTE feature
groups over one table or a simple join, joined to an entity table via scans and
key lookups) and TPC-H queries rewritten with CTEs (`tpch_q2`, `tpch_q11`,
`tpch_q13`, `tpch_q15`, `tpch_q22`, and the filter-first variants
`tpch_q2_ff` / `tpch_q22_ff`, whose CTE body is restricted by the outer
filter). They require TPC-H data loaded via
`.load_tpch`. Latencies are reported with microsecond precision (min/avg/max,
p95/p99/p99.9). Note: if the `tpch` database was loaded with an older CLI
version, run `.drop_tpch` and reload: `.load_tpch` now fills the tables by the
TPC-H data generation rules (specification clause 4.2.3), and older data has
other order keys and none of the dependencies between the tables. Data loaded
before 2026-11-28 also has its `CHAR` values filled with NUL bytes instead of
spaces, which the MySQL server and RonSQL return differently. Since 2026-11-30
`.load_tpch` partitions `lineitem` by `l_orderkey` and `partsupp` by
`ps_partkey`, so that a join into them reads one partition per key; the
queries run on an older load too, and `.bench_tpch` says when it finds one.

`.load_tpch --fanout Z` makes `lineitem` and `partsupp` fanout tables
instead (`PARTITION_HASH=1:1:Z`, RONDB-1074): the rows of an order, or of a
part, are spread over `Z` partitions, and a join into the table reads those
`Z` partitions per key. `--fanout 1`, the default, is the partitioning by the
key column. When either table exists in another layout, `.load_tpch` drops
it and creates it again before the load (run `.bench_tpch indexes` after
it). The summary of a `.bench_tpch` run names the layout of the two tables,
and its `frags` columns give the fragment scans the pushed joins started per
request (the DBSPJ counters `LOCAL_RANGE_SCANS_SENT`,
`REMOTE_RANGE_SCANS_SENT` and `LOCAL_TABLE_SCANS_SENT` of
`ndbinfo.counters`, read through the MySQL connection before and after the
timed requests; they count the whole cluster). A run on each layout compares
the cost of the fanout with the partitioning by key:

```
.load_tpch 0.2
.bench_tpch all 1 3
.load_tpch 0.2 --fanout 4
.bench_tpch indexes
.bench_tpch all 1 3
```

That comparison shows what a fanout table costs, not what it gains: a
TPC-H key has few rows (1 to 7 lineitems per order), and a join over many
orders reaches every fragment in both layouts. A fanout table gains where
a scan reads the many rows of one key, which it then reads in `Z` fragments
in parallel instead of in one. `.bench_tpch skew` makes that case on the
TPC-H data: the customers of one nation (6000 at scale factor 1), of which
the filter `c_mktsegment = 'BUILDING' AND c_acctbal > 5000.00` keeps about
550. It copies `customer` into `customer_nation`, keyed by
`(c_nationkey, c_custkey)`, once per layout, and runs four queries in each.
`c_nationkey` is its first column: NDB orders the primary-key columns by
their position in the table, not by `PRIMARY KEY (...)`, and
`PARTITION_HASH` takes its base key from the first of them.

| layout | `customer_nation` | a scan of one nation reads |
|--------|-------------------|----------------------------|
| `key` | `PARTITION BY KEY (c_nationkey)` | one fragment |
| `z2`, `z4` ... | `PARTITION_HASH=1:1:Z` | `Z` fragments, in parallel |
| `pk` | partitioned by the whole primary key | every fragment |

| query | shape |
|-------|-------|
| `scan_agg` | `COUNT`, `SUM`, `MAX` over the kept customers of a random nation, one scan |
| `scan_rows` | the kept customers of a random nation, as rows |
| `join_agg` | a pushed join from a random supplier to the kept customers of its nation, aggregated |
| `join_rows` | the same join, as rows |

The layouts default to `key`, the fanouts 2, 4, 8 ... up to the partition
count, and `pk`; the runs to 1 thread x 100 requests. The summary gives
each query in each layout, its fragment scans, and its average latency
against the `key` layout (`vs key`, above `1.00x` faster). In a fanout
layout the RonSQL EXPLAIN must show the pruning of the scan
(`Pruning: fanout interval of Z fragments on (c_nationkey)`), or the run
warns. `customer_nation` stays in the last layout; `.drop_tpch` drops it
with the database.

```
.bench_tpch skew                  # every layout, 1 x 100, both engines
.bench_tpch skew key z4 8 200     # key and fanout 4, 8 threads x 200
.bench_tpch skew join_rows ronsql
```

`.bench_tpch` runs all 22 TPC-H queries. Each has up to three forms: the
official one (MySQL only), the original one (the official query in RonSQL
dialect, same columns and rows, for the queries RonSQL runs as they are) and a
rewritten one (a shape RonSQL runs, or runs faster). The original and
rewritten forms run on both engines and the summary shows them side by side.

For MySQL on InnoDB as the baseline, `.load_tpch --engine innodb` creates the
tables as InnoDB tables instead of NDB tables and loads the same rows through
the MySQL server, one multi-row `REPLACE` per batch (RDRS writes NDB tables
only). `.bench_tpch` then runs the MySQL side of every form, and what is about
NDB only is left out: the partitioning of `lineitem` and `partsupp`,
`--fanout`, `.bench_tpch skew`, the RonSQL side with `check` and `verify`, and
the DBSPJ counters (the `frags` columns stay empty). The tables are always in
the `tpch` database, so a load is refused while they exist in the other
storage engine: `.drop_tpch` comes first.

```
.load_tpch 1 8 200                # NDB tables
.bench_tpch indexes
.bench_tpch all 1 3               # RonSQL and MySQL on NDB
.drop_tpch
.load_tpch 1 8 200 --engine innodb
.bench_tpch indexes
.bench_tpch all 1 3               # the same forms, MySQL on InnoDB
.bench_tpch official 1 3          # the official formulations
```

Started with `--no-rdrs`, the shell loads NDB tables through the MySQL server
too. It then also runs on a classical MySQL server, one without NDB:
`.load_tpch` and `.load_sql` create their tables in its default storage engine
(the shell says which) unless `--engine innodb` names it.

```
rondb --mysql-host <host> --mysql-port <port> --no-rdrs --no-rondis
```

Key format: `bench:key:<client>:<thread>:<key>:<row>`

Use `.client N` to set a client ID prefix for running multiple benchmark instances.

## The Magic: SQL on Rondis Data

RonDB stores Rondis data in NDB tables. This means you can:

1. Write with Rondis (fast, simple):
```
SET user:123 '{"name":"Alice","email":"alice@example.com"}'
SET user:456 '{"name":"Bob","email":"bob@example.com"}'
```

2. Query with SQL (powerful, flexible):
```sql
SELECT redis_key, value_start
FROM redis_0.string_keys
WHERE redis_key LIKE 'user:%'
```

3. Join with application tables:
```sql
SELECT u.name, o.total
FROM users u
JOIN redis_0.string_keys r ON r.redis_key = CONCAT('cart:', u.id)
```

## Project Structure

```
rondb-cli/
├── main.go                 # Entry point
├── cmd/
│   └── root.go             # Cobra commands
├── internal/
│   ├── client/
│   │   ├── rondis.go       # Rondis client wrapper
│   │   ├── mysql.go        # MySQL client wrapper
│   │   └── rest.go         # REST API client (RDRS2)
│   ├── dsl/
│   │   └── parser.go       # DSL parser for READ/BATCH commands
│   ├── shell/
│   │   └── repl.go         # Interactive shell with readline
│   ├── tui/
│   │   └── browser.go      # Database browser UI
│   └── ui/
│       ├── colors.go       # Terminal styling
│       └── table.go        # Table formatting
├── docs/
│   └── PHILOSOPHY.md       # Project principles
└── scripts/
    ├── start-rondb.sh      # Start local RonDB
    └── cleanup-rondb.sh    # Stop and clean up
```

## Development

### Prerequisites

- Go 1.21+
- Docker (for local RonDB)

### Build

```bash
go build -o rondb .
```

### Test manually

```bash
# Start RonDB
./scripts/start-rondb.sh

# In another terminal
rondb status
rondb
```

### Dependencies

- [cobra](https://github.com/spf13/cobra) - CLI framework
- [readline](https://github.com/chzyer/readline) - Interactive input with history
- [go-redis](https://github.com/redis/go-redis) - Redis client (for Rondis protocol)
- [go-sql-driver/mysql](https://github.com/go-sql-driver/mysql) - MySQL driver
- [tablewriter](https://github.com/olekukonko/tablewriter) - Table formatting
- [lipgloss](https://github.com/charmbracelet/lipgloss) - Terminal styling

## Philosophy

See [docs/PHILOSOPHY.md](docs/PHILOSOPHY.md) for design principles.

TL;DR:
- 3-minute win: connect, diagnose, decide
- One CLI, no ceremony
- Four interfaces (MySQL, RonSQL, REST API, Rondis) = one powerful shell
