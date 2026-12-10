/*
   Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is designed to work with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have either included with
   the program or referenced in the documentation.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

package shell

// .help bench: an overview that names the benchmarks, and a page on each
// (.help bench <topic>).  Every page fits a screen: benchHelpPageLines
// lines of benchHelpPageWidth columns, which TestBenchHelpPages checks.
// A page says what the benchmark measures, what it needs loaded and how to
// run it; the arguments of every command, one line each, are .help
// internal.

import (
	"fmt"
	"strings"

	"github.com/chzyer/readline"
)

const (
	// benchHelpPageLines is the most lines the overview or a page has.
	benchHelpPageLines = 40
	// benchHelpPageWidth is the longest line of the overview or a page.
	benchHelpPageWidth = 92
)

// benchHelpTopic is one page: .help bench <Name>.
type benchHelpTopic struct {
	Name string
	// Aliases are other words that find the page: the commands it is about.
	Aliases []string
	// Benchmark is false for a page that is about no benchmark of its own.
	Benchmark bool
	// Summary is the page's lines in the overview.
	Summary []string
	// Text is the page, with an empty line before and after as the other
	// help texts have.
	Text string
}

// benchHelpTopics are the pages, in the order of the overview.
var benchHelpTopics = []benchHelpTopic{
	{
		Name:      "rondis",
		Aliases:   []string{"bench_rondis", "load_rondis"},
		Benchmark: true,
		Summary: []string{
			"Rondis key-value: point reads and writes over the Redis protocol",
			"(.load_rondis, .bench_rondis)",
		},
		Text: `
Rondis benchmark: key-value operations over the Redis protocol

Measures the throughput and latency of point reads and writes on the Rondis port.
A read is an MGET of R keys, a write an MSET of R keys.  Load the keys first, with
the T, N and R that the benchmark will use.

  .load_rondis 4 1000 10               Load: 4 threads x 1000 requests x 10 rows
  .bench_rondis 4 1000 10 0            Read-only benchmark on those keys
  .bench_rondis 4 1000 10 20           20% of the requests write
  .bench_rondis_cont 4 1000 10 20 60   The same, continuously for 60 seconds
  .del_rondis 4 1000 10                Delete the keys

Arguments: [T] [N] [R] [W], and [S] for the continuous form.

A key is bench:key:<client>:<thread>:<key>:<row>.  .client N sets <client>, so
several shells can run the benchmark at once on keys of their own.
`,
	},
	{
		Name:      "sql",
		Aliases:   []string{"bench_sql", "load_sql", "bench_sql_scan"},
		Benchmark: true,
		Summary: []string{
			"SQL point and scan: SELECT and INSERT through the MySQL server",
			"(.load_sql, .bench_sql, .bench_sql_scan)",
		},
		Text: `
SQL benchmark: point and scan queries through the MySQL server

Measures the latency of SELECT and INSERT over the MySQL protocol on the table
test.sql_test.  Load its rows first with .load_sql, or with .load_rdrs (the same
table).  On a classical MySQL server, one without NDB, .load_sql creates the table
in the default storage engine of that server (start the shell with --no-rdrs).

  .load_sql 4 1000 10                  Load rows with INSERT
  .bench_sql 4 1000 10 0               Point reads: an IN list of R primary keys
  .bench_sql 4 1000 10 20              20% of the requests write
  .bench_sql_scan 4 1000 10            Scans on a part of the key (user_id only)
  .bench_sql_cont 4 1000 10 20 60      Reads and writes, continuously for 60 seconds
  .bench_sql_scan_cont 4 1000 10 60    Scans, continuously for 60 seconds
  .del_sql 4 1000 10                   Delete the rows
  .drop_sql                            Drop the table

Arguments: [T] [N] [R] [W], and [S] for the continuous forms.

.bench_sql <name> is another benchmark, a named analytics query on the MySQL
server: .help bench ronsql
`,
	},
	{
		Name:      "rdrs",
		Aliases:   []string{"bench_rdrs", "load_rdrs", "rest"},
		Benchmark: true,
		Summary: []string{
			"REST batch: batched primary key reads and writes through RDRS",
			"(.load_rdrs, .bench_rdrs)",
		},
		Text: `
RDRS benchmark: batched primary key operations through the REST server

Measures batches of primary key reads and writes through the RDRS REST API, on
the table of the SQL benchmark (test.sql_test).

  .load_rdrs 4 1000 10                 Load rows with batchwrite
  .bench_rdrs 4 1000 10 0              Batches of R primary key reads
  .bench_rdrs 4 1000 10 20             20% of the requests write
  .bench_rdrs_cont 4 1000 10 0 60      Continuously for 60 seconds
  .del_rdrs 4 1000 10                  Delete the rows with batchdelete

Arguments: [T] [N] [R] [W], and [S] for the continuous form.
`,
	},
	{
		Name:      "ronsql",
		Aliases:   []string{"bench_ronsql", "analytics", "queries"},
		Benchmark: true,
		Summary: []string{
			"Named analytics queries: aggregation and CTE queries on RonSQL,",
			"the MySQL server as baseline (.bench_ronsql, .bench_sql <name>)",
		},
		Text: `
Named analytics queries: RonSQL, and the MySQL server as the baseline

.bench_ronsql <name> measures the end-to-end latency of an analytic query through
the RonSQL REST endpoint: RonSQL prepares it and the data nodes aggregate.
.bench_sql <name> runs the same statement through the MySQL server.  The queries
read the tpch database: .load_tpch first (.help bench tpch).

  .bench_ronsql                        List the RonSQL queries with descriptions
  .bench_ronsql fs_point 4 100         One query, 4 threads x 100 requests (default 1 x 10)
  .bench_ronsql all 1 10               Every query, one after the other
  .bench_ronsql @q2_try.sql 1 100      The statement of a file: a rewrite to try
  .bench_sql list                      List the queries the MySQL server runs
  .bench_sql fs_point 4 100            The same statement through the MySQL server
  .bench_sql cte_tpch_q15              The CTE rewrite that .bench_ronsql tpch_q15 runs
  .bench_sql tpch_q15                  The official TPC-H formulation of Q15

Query families:
  core_*         one access path or execution stage each: PK lookup, IN list, index
                 range, full scan with and without a filter, few and many groups
  fs_*           online feature store: per-entity aggregate features from CTEs, joined
                 to entity tables; fs_floor (COUNT(*) of 5 rows) is the fixed cost
  offline_fs_*   offline materialization: CTEs per entity over whole tables
  tpch_q*        Q2, Q11, Q13, Q15 and Q22 rewritten with CTEs; in .bench_sql these
                 names are the official forms, and cte_tpch_q* the rewrites

A run starts with one warmup request.  It validates the query (an unsupported shape
fails at once with RonSQL's error) and prints its latency and row count.  A {KEY}
in a statement is replaced by a random entity key in each request.

Inspecting a query:
  .list_query_ronsql, .list_query_sql      Names and descriptions
  .query_ronsql <name>, .query_sql <name>  The SQL, with its placeholders
  .explain_ronsql <name>                   RonSQL's plan (nothing executes)
  .explain_sql <name>                      MySQL's EXPLAIN and its pushed-join notes

Where a RonSQL request spends its time: .help bench phases
`,
	},
	{
		Name:      "tpch",
		Aliases:   []string{"bench_tpch", "load_tpch", "tpc-h"},
		Benchmark: true,
		Summary: []string{
			"TPC-H, all 22 queries, on RonSQL and the MySQL server (.bench_tpch)",
		},
		Text: `
TPC-H, all 22 queries: RonSQL and the MySQL server on the same statement

A query has up to three forms:
  official    the TPC-H formulation in MySQL dialect; the MySQL server only
  original    the official query in RonSQL dialect, same columns and rows; for the
              queries RonSQL runs as they are
  rewritten   a shape RonSQL runs, or runs faster (CTEs for subqueries and derived tables)
The original and rewritten forms run on both engines, side by side in the summary.

  .load_tpch 1 8 200                   Load scale factor 1 (8 threads, batches of 200)
  .bench_tpch indexes                  Create the indexes the RonSQL forms use
  .bench_tpch                          The 22 queries: which run, and in which form
  .bench_tpch missing                  RonSQL features the official forms need
  .bench_tpch show q9                  The forms of Q9, and what differs
  .bench_tpch explain q9 rewritten     Its plan through RonSQL (add mysql for MySQL's)
  .bench_tpch check                    RonSQL parses and plans every form
  .bench_tpch verify                   Run each once on both engines, compare the results
  .bench_tpch original 1 3             The original forms, 1 thread x 3 requests
  .bench_tpch rewritten q4 q18 1 3     The rewritten forms of Q4 and Q18
  .bench_tpch all 1 3 ronsql           Both, on RonSQL only (ronsql | mysql | both)
  .bench_tpch official 1 1             The official forms on the MySQL server
  .bench_tpch q5 4 10                  Every form of Q5, 4 threads x 10 requests

check, verify and the runs take query names (q4, q4 q18) and these flags:
  --show                      print the SQL of each statement
  --straight                  MySQL joins in the statement's order, as RonSQL does
  --join-pushdown-aggregate   the data nodes aggregate MySQL's pushed joins; without
                              it the MySQL server does

RonSQL joins in the order of the statement, so each form names its tables in the
order that reads the fewest rows.  Run verify once after loading: check stops at
EXPLAIN, and RonSQL refuses some shapes only when it runs them.

.bench_tpch says when the data is of an older load, and how to reload it
(.drop_tpch, then .load_tpch and .bench_tpch indexes).

.load_tpch --engine innodb makes InnoDB tables (.drop_tpch first) and loads them through
the MySQL server; .bench_tpch then runs its MySQL side only: MySQL on InnoDB.  Without
RDRS (rondb --no-rdrs) every load goes through the MySQL server, also one without NDB.
Fanout tables and .bench_tpch skew: .help bench fanout
`,
	},
	{
		Name:      "fanout",
		Aliases:   []string{"skew", "fanout-tables"},
		Benchmark: true,
		Summary: []string{
			"Fanout tables: the rows of a key in Z partitions, on TPC-H and on a",
			"key with thousands of rows (.load_tpch --fanout, .bench_tpch skew)",
		},
		Text: `
Fanout tables: the rows of a key in Z partitions, and a key that gains from it

.load_tpch partitions lineitem by l_orderkey and partsupp by ps_partkey: the rows of an
order (a part) are in one partition, and a join from orders into lineitem reads one
partition per order.  .load_tpch --fanout Z makes the two tables fanout tables instead
(RONDB-1074): the rows of an order (a part) in Z partitions, which such a join then reads.
.load_tpch drops and creates again the two tables when their layout changes.

  .load_tpch 0.2                       Partitioned by the key column (fanout 1)
  .bench_tpch all 1 3
  .load_tpch 0.2 --fanout 4            The same data, lineitem and partsupp with fanout 4
  .bench_tpch indexes
  .bench_tpch all 1 3

The summary of a run names the layout and gives the fragment scans the pushed joins
started per request (frags), so a run on each layout compares them.

TPC-H has no query that gains from a fanout table: its keys have few rows.
.bench_tpch skew makes one: the customers of one nation (6000 at SF 1, about 550 of them
kept by its filter), in a copy of customer keyed by (c_nationkey, c_custkey) that it
creates again in each layout:
  key          a nation in one fragment
  z2, z4 ...   a fanout table: a nation in that many fragments, read in parallel
  pk           a nation in every fragment
The summary gives each query in each layout, and its latency against the key layout.

  .bench_tpch skew                     Every layout up to the partition count, 1 x 100
  .bench_tpch skew key z4 8 200        The key layout and fanout 4, 8 threads x 200
  .bench_tpch skew join_rows ronsql    One query, on RonSQL only

Fanout tables are NDB tables: not with --engine innodb, nor on a MySQL server without NDB.
`,
	},
	{
		Name:      "fs",
		Aliases:   []string{"fs_hw", "fs_load", "feature-store", "featurestore"},
		Benchmark: true,
		Summary: []string{
			"Feature-store serving: the statements Hopsworks sends",
			"(.fs_load, .bench_ronsql fs_hw)",
		},
		Text: `
Feature-store serving benchmarks (fs_hw): the statements Hopsworks sends

The statements of the Hopsworks online feature store: point and batch aggregates,
the newest N rows of an entity, snowflake joins, aggregates over the last N rows.
They read the database fs_bench.  .bench_sql runs the same text, and the MySQL
production twins (*_twin), through the MySQL server.

  .fs_load 1                               Load fs_bench at scale 1 (8 threads)
  .bench_ronsql fs_hw 1 200                Every fs_hw query, 1 thread x 200 requests
  .bench_ronsql fs_hw_collect5 1 5000      The newest 5 rows of one customer
  .bench_ronsql fs_hw_agg_last10 1 5000    Aggregates over the newest 10 rows
  .bench_sql fs_hw_agg_last10 1 5000       The same statement through the MySQL server
  .bench_sql fs_hw 1 200                   All of them, and the twins, on MySQL
  .query_ronsql fs_hw_agg_last10           The statement and its placeholders
  .fs_drop                                 Drop fs_bench

Scale 1 is 100k customers, about 5.4M rows and 4 GB of DataMemory; scale 0.1 still
has histories of 300 rows.

A query carries plan pins: the EXPLAIN of the warmup request is checked against
them, and a warning is printed when the plan differs.

The feature-store test framework (.fs_verify, .fs_fuzz, .fs_show, .fs_schema,
.fs_emit_mtr) compares results, it measures nothing: .help internal has its commands.
`,
	},
	{
		Name:    "phases",
		Aliases: []string{"phase", "x-ronsql-phases"},
		Summary: []string{
			"Where a RonSQL request spends its time (x-ronsql-phases)",
		},
		Text: `
Where a RonSQL request spends its time (x-ronsql-phases)

A RonSQL request that carries an x-ronsql-phases header gets the server's time per
phase back in a response header of that name, in microseconds (RDRS built with
RONSQL_PHASE_STATS, which is the default):

  prepare    parse, analyze, load, plan, compile
  execute    subquery, ndbprep, send, firstbatch, drain, print, close

close is the close of the scan and of the transaction; it waits for the data nodes
when a LIMIT stops a scan early.

.bench_ronsql asks for the header on every request, and prints avg, p95, p99 and
max per phase after the end-to-end figures.  The warmup request prints its own
values.

End-to-end latency minus prepare and execute is about what REST and HTTP cost.
fs_floor (COUNT(*) of 5 rows) is the fixed cost to compare other queries against.
`,
	},
	{
		Name:    "cluster",
		Aliases: []string{"mtr", "setup"},
		Summary: []string{
			"Start a benchmark cluster with MTR and connect to it",
		},
		Text: `
A benchmark cluster with MTR

MTR starts a MySQL server, data nodes and the REST server (RDRS), and leaves them
running:

  cd mysql-test
  ./mtr --suite=rdrs2-ronsqltpch ronsql_bench_setup --start-and-exit
  grep ServerPort var/rdrs.1.1_config.json     The REST port (no TLS)

Connect with the ports MTR chose:

  rondb --mysql-port <mysqld port> --rdrs-port <REST port> --no-rondis

.help start has the connection flags and environment variables.
`,
	},
}

// benchHelpOverview is .help bench without a topic: what there is to
// benchmark, and the page on each.
func benchHelpOverview() string {
	var b strings.Builder
	b.WriteString(`
RonDB CLI benchmarks

Every benchmark runs from this shell with T threads, each on a connection of its
own, and reports throughput and latency (min/avg/max, p95/p99/p99.9; below 1 ms in
microseconds).  Each has a page:

`)
	const command = "  .help bench %-8s  "
	indent := strings.Repeat(" ", len(fmt.Sprintf(command, "")))
	row := func(t *benchHelpTopic) {
		for i, line := range t.Summary {
			if i == 0 {
				b.WriteString(fmt.Sprintf(command, t.Name) + line + "\n")
			} else {
				b.WriteString(indent + line + "\n")
			}
		}
	}
	for i := range benchHelpTopics {
		if benchHelpTopics[i].Benchmark {
			row(&benchHelpTopics[i])
		}
	}
	b.WriteString("\n")
	for i := range benchHelpTopics {
		if !benchHelpTopics[i].Benchmark {
			row(&benchHelpTopics[i])
		}
	}
	b.WriteString("  .help internal        Every benchmark command with its arguments, one line each\n")
	b.WriteString(`
Parameters: T = threads, N = requests per thread (T x N in all), R = rows per request,
            W = percentage of writes (0 = reads only), S = seconds, SF = scale factor
Defaults:   T=4 N=100 R=10 W=0 S=60; .bench_ronsql and .bench_sql <name>: T=1 N=10;
            .bench_tpch runs: T=1 N=3; .load_tpch: SF=1 T=4, batches of 100
Tips:       .client N gives this shell a key prefix of its own, so that several shells
            can run the first three benchmarks at once
            .debug 1 prints every request and response
`)
	return b.String()
}

// findBenchHelpTopic returns the page a word names: a topic or one of its
// aliases, in any case, with or without the dot of a command.  nil when
// there is no such page.
func findBenchHelpTopic(word string) *benchHelpTopic {
	word = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(word), "."))
	for i := range benchHelpTopics {
		t := &benchHelpTopics[i]
		if t.Name == word {
			return t
		}
		for _, alias := range t.Aliases {
			if alias == word {
				return t
			}
		}
	}
	return nil
}

// benchHelpTopicNames returns the names of the pages, in overview order.
func benchHelpTopicNames() []string {
	names := make([]string, 0, len(benchHelpTopics))
	for i := range benchHelpTopics {
		names = append(names, benchHelpTopics[i].Name)
	}
	return names
}

// benchHelpText returns what .help bench <args> prints: the overview
// without a topic, the page of a topic.
func benchHelpText(args []string) (string, error) {
	if len(args) == 0 {
		return benchHelpOverview(), nil
	}
	if len(args) > 1 {
		return "", fmt.Errorf("usage: .help bench [%s]", strings.Join(benchHelpTopicNames(), " | "))
	}
	topic := findBenchHelpTopic(args[0])
	if topic == nil {
		return "", fmt.Errorf("no benchmark help on %q: the pages are %s (.help bench says what each is about)",
			args[0], strings.Join(benchHelpTopicNames(), ", "))
	}
	return topic.Text, nil
}

// printHelpBench prints .help bench [topic].
func (s *Shell) printHelpBench(args []string) error {
	text, err := benchHelpText(args)
	if err != nil {
		return err
	}
	fmt.Println(text)
	return nil
}

// benchHelpCompletions are the topics, for completion after ".help bench".
func benchHelpCompletions() []readline.PrefixCompleterInterface {
	items := make([]readline.PrefixCompleterInterface, 0, len(benchHelpTopics))
	for _, name := range benchHelpTopicNames() {
		items = append(items, readline.PcItem(name))
	}
	return items
}
