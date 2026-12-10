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

// .bench_tpch: the 22 TPC-H queries against RonSQL, with the MySQL server
// as the comparison on the same statement.
//
// Every query of the registry (tpchQueries, tpch_queries.go) has up to
// three forms:
//
//   - official:  the TPC-H formulation in MySQL dialect.  MySQL only: the
//     reference result and the "what the user would write" baseline.
//   - original:  the official query in RonSQL dialect, changed only
//     mechanically (comma joins written as JOIN ... ON in an order, BETWEEN
//     as a range, date arithmetic as a literal), with the same columns and
//     rows.  Empty when RonSQL cannot run the query as it is.
//   - rewritten: the query in a shape RonSQL runs (CTEs for subqueries and
//     derived tables, a join order RonSQL's fixed order makes efficient, a
//     pivot for a GROUP BY expression).  Empty when the original form is
//     already the efficient one, or when there is no rewrite.
//
// The original and rewritten forms are plain SQL that mysqld accepts too,
// so each of them runs on both engines: .bench_tpch original and
// .bench_tpch rewritten report RonSQL and MySQL side by side, and
// .bench_tpch verify compares the two results.
//
// The command reuses the .bench_ronsql / .bench_sql runners
// (benchRonSQLQuery, benchSQLQuery in ronsql_bench.go); it only adds the
// registry, the phases and the summary.

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/chzyer/readline"
	"github.com/logicalclocks/rondb/tools/rondb-cli/internal/fsq/exec"
	"github.com/logicalclocks/rondb/tools/rondb-cli/internal/ui"
)

const (
	benchCatTPCH22 = "tpch22" // the 22 TPC-H queries of .bench_tpch
	tpchDatabase   = "tpch"
	// Defaults of a .bench_tpch run: the queries take seconds, not
	// microseconds, so fewer requests than .bench_ronsql's 10.
	tpchDefaultThreads  = 1
	tpchDefaultRequests = 3
)

// tpchForm selects one of the formulations of a TPC-H query.
type tpchForm int

const (
	tpchFormOfficial tpchForm = iota
	tpchFormOriginal
	tpchFormRewritten
)

var tpchFormNames = [...]string{"official", "original", "rewritten"}

func (f tpchForm) String() string { return tpchFormNames[f] }

func parseTPCHForm(name string) (tpchForm, bool) {
	for i, n := range tpchFormNames {
		if strings.EqualFold(n, name) {
			return tpchForm(i), true
		}
	}
	return 0, false
}

// tpchQuery is one TPC-H query and what RonSQL can do with it.
type tpchQuery struct {
	Num   int
	Title string
	// Official is the TPC-H formulation in MySQL dialect, with the
	// validation values of the specification as literals.
	Official string
	// Original is the official query in RonSQL dialect (see the file
	// comment); empty when RonSQL cannot run it.
	Original string
	// Rewritten is the RonSQL-shaped rewrite; empty when there is none.
	Rewritten string
	// Blockers names the constructs of the official query that RonSQL
	// refuses (why Original is empty).
	Blockers []string
	// Deviation says how the result of Rewritten differs from the official
	// one (a pivot, a division left to the client); empty when it has the
	// same columns and rows.
	Deviation string
	// Missing lists keys of tpchFeatures: what RonSQL lacks to run the
	// official query, beyond its spelling.  Set exactly when Original is
	// empty.
	Missing []string
	// Dialect lists keys of tpchFeatures for what the original form
	// changed in the official text (arithmetic on constants, a join
	// order), or for a query without one, what the official text has that
	// RonSQL's parser refuses (NOT IN).  Empty when Original is the
	// official text.
	Dialect []string
	// Indexes lists names of tpchExtraIndexes the RonSQL forms use.
	Indexes []string
	// Note is anything else worth knowing before reading the figures.
	Note string
}

func (q *tpchQuery) label() string { return "q" + strconv.Itoa(q.Num) }

// sqlOf returns the statement of a form, "" when the query has none.
func (q *tpchQuery) sqlOf(f tpchForm) string {
	switch f {
	case tpchFormOriginal:
		return q.Original
	case tpchFormRewritten:
		return q.Rewritten
	default:
		return q.Official
	}
}

// benchEntry is the form as an entry the .bench_ronsql / .bench_sql
// runners take.
func (q *tpchQuery) benchEntry(f tpchForm) *RonSQLBenchQuery {
	return &RonSQLBenchQuery{
		Name:        fmt.Sprintf("tpch_q%d_%s", q.Num, f),
		Category:    benchCatTPCH22,
		MySQLOnly:   f == tpchFormOfficial,
		Description: fmt.Sprintf("TPC-H Q%d %s, %s form", q.Num, q.Title, f),
		Database:    tpchDatabase,
		SQL:         q.sqlOf(f),
		// tpchRunForm prints the statement, once for both engines and only
		// when asked to.
		QuietSQL: true,
	}
}

// tpchShowFlag is the argument that makes check, verify and the runs print
// each statement.
const tpchShowFlag = "--show"

// tpchStraightFlag is the argument that makes the MySQL server join in the
// order a statement names its tables, as RonSQL does: what its optimizer
// costs a statement when it does not choose the order.
const tpchStraightFlag = "--straight"

func tpchIsStraightFlag(arg string) bool {
	switch strings.ToLower(arg) {
	case tpchStraightFlag, "--straight-join", "--straight_join":
		return true
	}
	return false
}

// tpchSelectKeyword matches a quoted span or the SELECT keyword.  The
// quoted spans come first, so a SELECT inside a literal or a quoted name is
// part of their match and not a keyword.
var tpchSelectKeyword = regexp.MustCompile(
	`(?i)'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.|"")*"|` + "`[^`]*`" + `|\bSELECT\b`)

// tpchStraightJoin returns the statement with STRAIGHT_JOIN in every
// SELECT: the main query, CTE bodies and subqueries are each a query block
// with a join order of its own, and the option fixes the order of the one
// block it stands in.
func tpchStraightJoin(sql string) string {
	return tpchSelectKeyword.ReplaceAllStringFunc(sql, func(match string) string {
		if strings.EqualFold(match, "SELECT") {
			return match + " STRAIGHT_JOIN"
		}
		return match
	})
}

// tpchJoinAggVar is the MySQL session variable that lets the data nodes
// aggregate the rows of a pushed join, instead of sending them to the MySQL
// server to aggregate.  .bench_tpch sets it on every MySQL connection it
// opens: OFF, the MySQL server as it has always run a join, unless
// tpchJoinAggFlag asks for ON.  So the run does not depend on what the
// server is configured with (the server's own default is OFF, the my.cnf
// of the ronsqlcrunch MTR suite sets ON).
const tpchJoinAggVar = "ndb_join_pushdown_aggregate"

// tpchJoinAggFlag is the argument that turns tpchJoinAggVar on.
const tpchJoinAggFlag = "--join-pushdown-aggregate"

// tpchJoinAggArg reads tpchJoinAggFlag: alone or with =on it asks for ON,
// with =off for the default.  The variable's own spelling is taken too
// (--ndb_join_pushdown_aggregate).  isFlag is false for an argument that is
// something else.
func tpchJoinAggArg(arg string) (on, isFlag bool, err error) {
	name, value, hasValue := strings.Cut(strings.ToLower(arg), "=")
	name = strings.ReplaceAll(name, "_", "-")
	if name != tpchJoinAggFlag && name != "--ndb-join-pushdown-aggregate" {
		return false, false, nil
	}
	if !hasValue {
		return true, true, nil
	}
	switch value {
	case "on", "1", "true":
		return true, true, nil
	case "off", "0", "false":
		return false, true, nil
	}
	return false, true, fmt.Errorf("invalid argument: %s (%s, %s=on or %s=off)",
		arg, tpchJoinAggFlag, tpchJoinAggFlag, tpchJoinAggFlag)
}

// tpchJoinAggValue is the value the variable gets.
func tpchJoinAggValue(on bool) string {
	if on {
		return "ON"
	}
	return "OFF"
}

// tpchMySQLSession returns the system variables .bench_tpch sets on its
// MySQL connections: tpchJoinAggVar, ON or OFF.  A MySQL server without the
// variable cannot aggregate a pushed join in the data nodes: it gets no
// setting, and asking it for ON is an error.
func (s *Shell) tpchMySQLSession(joinAgg bool) (map[string]string, error) {
	_, rows, _, err := s.mysqlClient.Query("SHOW VARIABLES LIKE '" + tpchJoinAggVar + "'")
	if err != nil {
		return nil, fmt.Errorf("reading %s of the MySQL server: %w", tpchJoinAggVar, err)
	}
	if len(rows) == 0 {
		if joinAgg {
			return nil, fmt.Errorf("the MySQL server has no %s: it cannot aggregate a pushed join in the data nodes",
				tpchJoinAggVar)
		}
		return nil, nil
	}
	return map[string]string{tpchJoinAggVar: tpchJoinAggValue(joinAgg)}, nil
}

// tpchJoinAggNote says in one line what the MySQL side runs with.
func tpchJoinAggNote(session map[string]string) string {
	switch session[tpchJoinAggVar] {
	case "ON":
		return fmt.Sprintf("MySQL: %s = ON, the data nodes aggregate the rows of a pushed join", tpchJoinAggVar)
	case "OFF":
		return fmt.Sprintf("MySQL: %s = OFF, the MySQL server aggregates the rows of a pushed join (%s turns it on)",
			tpchJoinAggVar, tpchJoinAggFlag)
	}
	return fmt.Sprintf("MySQL: the server has no %s, it aggregates the rows of a pushed join itself", tpchJoinAggVar)
}

// tpchPrintSQL prints the statement of a form under a heading.
func tpchPrintSQL(q *tpchQuery, f tpchForm) {
	fmt.Println()
	fmt.Println(ui.Info(fmt.Sprintf("-- %s %s", q.label(), f)))
	fmt.Println(strings.TrimSpace(q.sqlOf(f)))
}

// findTPCHQuery resolves "q5", "Q05" or "5".
func findTPCHQuery(arg string) *tpchQuery {
	arg = strings.TrimLeft(strings.ToLower(arg), "q")
	n, err := strconv.Atoi(arg)
	if err != nil {
		return nil
	}
	for i := range tpchQueries {
		if tpchQueries[i].Num == n {
			return &tpchQueries[i]
		}
	}
	return nil
}

// tpchSelection is the queries a command runs, by number: all 22 when it
// is empty.
type tpchSelection map[int]bool

// list returns the selected queries in the order of the registry.
func (sel tpchSelection) list() []*tpchQuery {
	var queries []*tpchQuery
	for i := range tpchQueries {
		if len(sel) == 0 || sel[tpchQueries[i].Num] {
			queries = append(queries, &tpchQueries[i])
		}
	}
	return queries
}

// labels names the selected queries: "q4 q18".
func (sel tpchSelection) labels() string {
	var names []string
	for _, q := range sel.list() {
		names = append(names, q.label())
	}
	return strings.Join(names, " ")
}

// tpchQueryWord reports whether a word has the form of a query name: q and
// digits, or digits alone where bare is set.
func tpchQueryWord(word string, bare bool) bool {
	digits := word
	if strings.HasPrefix(strings.ToLower(word), "q") {
		digits = word[1:]
	} else if !bare {
		return false
	}
	if digits == "" {
		return false
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// tpchSelectArg adds the queries an argument names to sel: "q5", or a list
// "q5,q18".  It reports false for an argument that is no query name, which
// the caller reads as something else; a query name that is none of the 22
// is an error.  bare also takes "5", for a command where a number cannot be
// a thread or request count; after the first name of a list the q is
// optional everywhere ("q5,18").
func tpchSelectArg(arg string, bare bool, sel tpchSelection) (bool, error) {
	words := strings.Split(arg, ",")
	if !tpchQueryWord(words[0], bare) {
		return false, nil
	}
	for _, word := range words {
		if word == "" {
			continue
		}
		q := findTPCHQuery(word)
		if q == nil {
			return true, fmt.Errorf("no such TPC-H query: %s (q1 .. q%d)", word, len(tpchQueries))
		}
		sel[q.Num] = true
	}
	return true, nil
}

// tpchBenchCompletions returns completer items for .bench_tpch.
func tpchBenchCompletions() []readline.PrefixCompleterInterface {
	queries := make([]readline.PrefixCompleterInterface, 0, len(tpchQueries))
	for i := range tpchQueries {
		queries = append(queries, readline.PcItem(tpchQueries[i].label()))
	}
	// what check, verify and the runs take: queries and the flags
	run := append([]readline.PrefixCompleterInterface{
		readline.PcItem(tpchShowFlag), readline.PcItem(tpchStraightFlag),
		readline.PcItem(tpchJoinAggFlag)}, queries...)
	items := []readline.PrefixCompleterInterface{
		readline.PcItem("list"),
		readline.PcItem("missing"),
		readline.PcItem("show", queries...),
		readline.PcItem("explain", queries...),
		readline.PcItem("indexes", readline.PcItem(tpchOutsideFlag)),
		readline.PcItem("check", run...),
		readline.PcItem("verify", run...),
		readline.PcItem("original", run...),
		readline.PcItem("rewritten", run...),
		readline.PcItem("official", run...),
		readline.PcItem("all", run...),
		readline.PcItem("skew", tpchSkewCompletions()...),
	}
	for i := range tpchQueries {
		items = append(items, readline.PcItem(tpchQueries[i].label(), run...))
	}
	return items
}

func tpchUsage() string {
	return `usage:
  .bench_tpch [list]                        The 22 queries and what RonSQL runs of each
  .bench_tpch missing                       RonSQL features the official queries need, by query
  .bench_tpch show <qN> [form]              Print the SQL of a query (official | original | rewritten)
  .bench_tpch explain <qN> [form] [engine]  EXPLAIN through RonSQL (default) or mysql
  .bench_tpch indexes [--outside]           Create the secondary indexes the RonSQL forms join through
  .bench_tpch check [qN ...]                Parse and plan the RonSQL forms (EXPLAIN, nothing executes)
  .bench_tpch verify [qN ...] [original|rewritten]  Run once on both engines and compare the results
  .bench_tpch original [qN ...] [T] [N] [engine]   Phase 1: the queries RonSQL runs as they are
  .bench_tpch rewritten [qN ...] [T] [N] [engine]  Phase 2: the rewritten queries
  .bench_tpch all [qN ...] [T] [N] [engine]        Phase 1, then phase 2
  .bench_tpch official [qN ...] [T] [N]            The official formulations on the MySQL server
  .bench_tpch <qN> [qN ...] [T] [N] [engine]       Every form of the named queries
  .bench_tpch skew [layout ...] [query ...] [T] [N] [engine]
                                            The customers of one nation (thousands of rows, hundreds
                                            kept) in a table partitioned by nation (key), a fanout
                                            table on it (z2, z4 ...) and one partitioned by its whole
                                            primary key (pk); default every layout, 1 x 100.
                                            Queries: scan_agg, scan_rows, join_agg, join_rows
  .bench_tpch @<file> [T] [N] [engine]             The one statement of a file, run as a form is: a
                                            rewrite to try.  RonSQL hints the statement starts with
                                            (FRAGS_PER_WORKER = n, PARALLEL_SCANS = n,
                                            DYN_FIRST_MATCH = 0|1) stay off the MySQL side.
                                            RonSQL only, in a database of choice:
                                            .bench_ronsql @<file> [T] [N] [database]
  qN: the queries to run (q4, q4 q18 or q4,q18).  Every query when none is named.
  --outside: with indexes, also create the indexes that help a query and that the TPC-H rules do
              not allow (the order date as an index bound for Q3, Q5, Q8 and Q10).  A run warns
              while one is there: its timings are not those of a run by the rules.
  --show: with check, verify or a run, print the SQL of each statement.
  --straight: with verify, a run or explain ... mysql, the MySQL server joins in the order
              of the statement (SELECT STRAIGHT_JOIN in every SELECT), as RonSQL does.
  --join-pushdown-aggregate: with verify, a run or explain ... mysql, the MySQL sessions run
              with ndb_join_pushdown_aggregate = ON (the data nodes aggregate a pushed join).
              Without it they run with OFF, whatever the server is configured with.
  engine: both (default) | ronsql | mysql.  T threads x N requests, default 1 x 3.`
}

// runBenchTPCH dispatches .bench_tpch.
func (s *Shell) runBenchTPCH(args []string) error {
	if len(args) == 0 {
		s.listTPCH()
		return nil
	}
	sub := strings.ToLower(args[0])
	rest := args[1:]
	if strings.HasPrefix(args[0], ronsqlBenchFilePrefix) {
		return s.tpchBenchFile(strings.TrimPrefix(args[0], ronsqlBenchFilePrefix), rest)
	}
	switch sub {
	case "list":
		s.listTPCH()
		return nil
	case "missing", "features":
		s.listTPCHMissing()
		return nil
	case "help":
		fmt.Println(tpchUsage())
		return nil
	case "show", "query":
		return s.showTPCH(rest)
	case "explain":
		return s.explainTPCH(rest)
	case "indexes":
		outside := false
		for _, arg := range rest {
			if !strings.EqualFold(arg, tpchOutsideFlag) {
				return fmt.Errorf("%s", tpchIndexesUsage)
			}
			outside = true
		}
		return s.tpchCreateIndexes(outside)
	case "check":
		return s.tpchCheck(rest)
	case "verify":
		return s.tpchVerify(rest)
	case "skew":
		return s.tpchBenchSkew(rest)
	case "original", "rewritten", "official", "all":
		opts, err := s.parseTPCHRunOpts(rest, sub == "official")
		if err != nil {
			return err
		}
		return s.tpchBenchPhases(sub, opts)
	}
	named := tpchSelection{}
	if isQuery, err := tpchSelectArg(sub, true, named); isQuery {
		if err != nil {
			return err
		}
		opts, err := s.parseTPCHRunOpts(rest, false)
		if err != nil {
			return err
		}
		for num := range named {
			opts.queries[num] = true
		}
		return s.tpchBenchQueries(opts)
	}
	return fmt.Errorf("unknown .bench_tpch argument: %s\n%s", args[0], tpchUsage())
}

// ---- listing ----------------------------------------------------------

func tpchYesNo(sql string) string {
	if sql == "" {
		return "no"
	}
	return "yes"
}

// tpchCounts returns how many queries run in their original form, how many
// of the others have a rewrite, and how many have no RonSQL form.
func tpchCounts() (original, rewrittenOnly, none int) {
	for i := range tpchQueries {
		q := &tpchQueries[i]
		switch {
		case q.Original != "":
			original++
		case q.Rewritten != "":
			rewrittenOnly++
		default:
			none++
		}
	}
	return
}

// listTPCH prints the support matrix of the registry.
func (s *Shell) listTPCH() {
	fmt.Println()
	fmt.Println(ui.Info("TPC-H on RonSQL: the 22 queries (database tpch, load with .load_tpch)"))
	fmt.Println()
	fmt.Printf("  %-5s %-34s %-9s %-10s %s\n", "query", "title", "original", "rewritten", "result of the rewrite")
	for i := range tpchQueries {
		q := &tpchQueries[i]
		result := ""
		switch {
		case q.Rewritten == "" && q.Original == "":
			result = "no RonSQL form"
		case q.Rewritten != "" && q.Deviation == "":
			result = "same columns and rows"
		case q.Rewritten != "":
			result = q.Deviation
		}
		fmt.Printf("  %-5s %-34s %-9s %-10s %s\n", q.label(), q.Title,
			tpchYesNo(q.Original), tpchYesNo(q.Rewritten), result)
	}
	original, rewrittenOnly, none := tpchCounts()
	fmt.Println()
	fmt.Printf("  %d of %d run in their original form; %d more run rewritten; %d have no RonSQL form.\n",
		original, len(tpchQueries), rewrittenOnly, none)
	asWritten := 0
	for i := range tpchQueries {
		if tpchQueries[i].Original == tpchQueries[i].Official {
			asWritten++
		}
	}
	fmt.Println("  \"original\" is the official query as RonSQL takes it, with the same columns and rows:")
	fmt.Printf("  the official text itself for %d queries, changed where RonSQL needs it for the others\n", asWritten)
	fmt.Println("  (.bench_tpch missing).")
	fmt.Println()
	fmt.Println(tpchUsage())
	fmt.Println()
}

// listTPCHMissing prints the features RonSQL lacks, each with the queries
// whose official form needs it: first those that block a query, then the
// spelling the original forms had to change.
func (s *Shell) listTPCHMissing() {
	blocking := map[string][]string{}
	spelling := map[string][]string{}
	for i := range tpchQueries {
		q := &tpchQueries[i]
		for _, key := range q.Missing {
			blocking[key] = append(blocking[key], q.label())
		}
		for _, key := range q.Dialect {
			spelling[key] = append(spelling[key], q.label())
		}
	}
	printGroup := func(title string, byFeature map[string][]string) {
		fmt.Println(ui.Info(title))
		fmt.Println()
		for _, f := range tpchFeatures {
			queries := byFeature[f.Key]
			if len(queries) == 0 {
				continue
			}
			fmt.Printf("  %s\n", f.Text)
			fmt.Printf("      %d: %s\n", len(queries), strings.Join(queries, " "))
			delete(byFeature, f.Key)
		}
		// A key missing from tpchFeatures is a registry error; show it
		// rather than drop it (TestTPCHRegistry fails on it too).
		var unknown []string
		for key := range byFeature {
			unknown = append(unknown, key)
		}
		sort.Strings(unknown)
		for _, key := range unknown {
			fmt.Printf("  %s (not described in tpchFeatures)\n      %s\n", key, strings.Join(byFeature[key], " "))
		}
		fmt.Println()
	}
	original, _, _ := tpchCounts()
	fmt.Println()
	printGroup(fmt.Sprintf("Features that keep %d of the %d official queries from running, by the queries that need each",
		len(tpchQueries)-original, len(tpchQueries)), blocking)
	printGroup("What the original forms write differently from the official text, or the official text has and "+
		"RonSQL's parser refuses", spelling)
}

// showTPCH prints one query: what runs, why not, and the SQL.
func (s *Shell) showTPCH(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: .bench_tpch show <qN> [official|original|rewritten]")
	}
	q := findTPCHQuery(args[0])
	if q == nil {
		return fmt.Errorf("unknown TPC-H query: %s (q1 .. q22)", args[0])
	}
	forms := []tpchForm{tpchFormOfficial, tpchFormOriginal, tpchFormRewritten}
	if len(args) > 1 {
		f, ok := parseTPCHForm(args[1])
		if !ok {
			return fmt.Errorf("unknown form: %s (official, original or rewritten)", args[1])
		}
		forms = []tpchForm{f}
	}
	fmt.Println()
	fmt.Println(ui.Info(fmt.Sprintf("TPC-H Q%d - %s", q.Num, q.Title)))
	fmt.Printf("  Original form on RonSQL: %s   Rewritten form: %s\n", tpchYesNo(q.Original), tpchYesNo(q.Rewritten))
	for _, b := range q.Blockers {
		fmt.Printf("  Blocks the original: %s\n", b)
	}
	if q.Deviation != "" {
		fmt.Printf("  Result of the rewrite: %s\n", q.Deviation)
	}
	if len(q.Missing) > 0 {
		fmt.Println("  RonSQL lacks:")
		for _, key := range q.Missing {
			fmt.Printf("    - %s\n", tpchFeatureText(key))
		}
	}
	if q.Original != "" && q.Original == q.Official {
		fmt.Println("  The original form is the official text.")
	}
	if len(q.Dialect) > 0 {
		if q.Original != "" {
			fmt.Println("  What the original form writes differently from the official text:")
		} else {
			fmt.Println("  Spelling of the official text RonSQL's parser refuses:")
		}
		for _, key := range q.Dialect {
			fmt.Printf("    - %s\n", tpchFeatureText(key))
		}
	}
	if len(q.Indexes) > 0 {
		fmt.Printf("  Indexes beyond .load_tpch: %s (.bench_tpch indexes)\n", strings.Join(q.Indexes, ", "))
	}
	if q.Note != "" {
		fmt.Printf("  Note: %s\n", q.Note)
	}
	for _, f := range forms {
		fmt.Println()
		sql := q.sqlOf(f)
		if sql == "" {
			fmt.Println(ui.Info(fmt.Sprintf("-- %s: none", f)))
			continue
		}
		engines := "RonSQL and MySQL"
		if f == tpchFormOfficial {
			engines = "MySQL only"
		}
		fmt.Println(ui.Info(fmt.Sprintf("-- %s (%s)", f, engines)))
		fmt.Println(strings.TrimSpace(sql))
	}
	fmt.Println()
	return nil
}

// explainTPCH implements .bench_tpch explain <qN> [form] [ronsql|mysql].
func (s *Shell) explainTPCH(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: .bench_tpch explain <qN> [original|rewritten|official] [ronsql|mysql]")
	}
	q := findTPCHQuery(args[0])
	if q == nil {
		return fmt.Errorf("unknown TPC-H query: %s (q1 .. q22)", args[0])
	}
	form := tpchFormOriginal
	if q.Original == "" {
		form = tpchFormRewritten
	}
	formGiven := false
	onMySQL := false
	straight, joinAgg := false, false
	for _, a := range args[1:] {
		if tpchIsStraightFlag(a) {
			straight = true
			continue
		}
		if on, isFlag, err := tpchJoinAggArg(a); isFlag {
			if err != nil {
				return err
			}
			joinAgg = on
			continue
		}
		switch strings.ToLower(a) {
		case "mysql", "sql":
			onMySQL = true
		case "ronsql":
			onMySQL = false
		default:
			f, ok := parseTPCHForm(a)
			if !ok {
				return fmt.Errorf("unknown argument: %s (a form, ronsql | mysql, %s or %s)",
					a, tpchStraightFlag, tpchJoinAggFlag)
			}
			form, formGiven = f, true
		}
	}
	if form == tpchFormOfficial {
		onMySQL = true
	}
	if straight && !onMySQL {
		return fmt.Errorf("%s forces the join order on the MySQL server: .bench_tpch explain %s %s mysql %s",
			tpchStraightFlag, q.label(), form, tpchStraightFlag)
	}
	if joinAgg && !onMySQL {
		return fmt.Errorf("%s sets a variable of the MySQL server: .bench_tpch explain %s %s mysql %s",
			tpchJoinAggFlag, q.label(), form, tpchJoinAggFlag)
	}
	if q.sqlOf(form) == "" {
		if formGiven {
			return fmt.Errorf("%s has no %s form (.bench_tpch show %s)", q.label(), form, q.label())
		}
		return fmt.Errorf("%s has no RonSQL form (.bench_tpch show %s); explain the official one with: .bench_tpch explain %s official",
			q.label(), q.label(), q.label())
	}
	entry := q.benchEntry(form)
	if onMySQL {
		if s.mysqlClient == nil {
			return fmt.Errorf("MySQL not connected. Cannot explain on the MySQL server.")
		}
		session, err := s.tpchMySQLSession(joinAgg)
		if err != nil {
			return err
		}
		entry.MySQLSession = session
		if straight {
			entry.SQL = tpchStraightJoin(entry.SQL)
			entry.Description += ", join order forced with STRAIGHT_JOIN"
		}
		if value := session[tpchJoinAggVar]; value != "" {
			entry.Description += fmt.Sprintf(", %s = %s", tpchJoinAggVar, value)
		}
		return s.explainSQLQuery(entry)
	}
	if s.restClient == nil {
		return fmt.Errorf("REST API not connected. Cannot explain through RonSQL.")
	}
	return s.explainRonSQLQuery(entry)
}

// ---- indexes ----------------------------------------------------------

// tpchCellString renders a value database/sql returned for a string column.
func tpchCellString(v interface{}) string {
	switch x := v.(type) {
	case nil:
		return ""
	case []byte:
		return string(x)
	case string:
		return x
	default:
		return fmt.Sprint(x)
	}
}

// tpchIndexColumns returns, per table of the tpch database, the column
// lists of its ordered indexes (the primary key included unless it is
// USING HASH).
func (s *Shell) tpchIndexColumns() (map[string][][]string, error) {
	if s.mysqlClient == nil {
		return nil, fmt.Errorf("MySQL not connected")
	}
	_, rows, _, err := s.mysqlClient.Query(
		"SELECT TABLE_NAME, INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS " +
			"WHERE TABLE_SCHEMA = '" + tpchDatabase + "' AND INDEX_TYPE <> 'HASH' " +
			"ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX")
	if err != nil {
		return nil, err
	}
	result := map[string][][]string{}
	lastTable, lastIndex := "", ""
	for _, row := range rows {
		if len(row) < 3 {
			continue
		}
		table := strings.ToLower(tpchCellString(row[0]))
		index := tpchCellString(row[1])
		column := strings.ToLower(tpchCellString(row[2]))
		if table != lastTable || index != lastIndex {
			result[table] = append(result[table], nil)
			lastTable, lastIndex = table, index
		}
		last := len(result[table]) - 1
		result[table][last] = append(result[table][last], column)
	}
	return result, nil
}

// tpchIndexPresent reports whether some ordered index of the table starts
// with the wanted columns, in that order: the forms also join through a
// shorter prefix of the index (lineitem from part alone).
func tpchIndexPresent(existing map[string][][]string, want tpchIndex) bool {
	wanted := want.columnList()
	for _, cols := range existing[want.Table] {
		if len(cols) < len(wanted) {
			continue
		}
		same := true
		for i, w := range wanted {
			if cols[i] != w {
				same = false
				break
			}
		}
		if same {
			return true
		}
	}
	return false
}

// tpchMissingIndexes returns the extra indexes that are not there yet.
func (s *Shell) tpchMissingIndexes() ([]tpchIndex, error) {
	existing, err := s.tpchIndexColumns()
	if err != nil {
		return nil, err
	}
	if len(existing) == 0 {
		return nil, fmt.Errorf("the %s database has no tables", tpchDatabase)
	}
	var missing []tpchIndex
	for _, idx := range tpchExtraIndexes {
		if !tpchIndexPresent(existing, idx) {
			missing = append(missing, idx)
		}
	}
	return missing, nil
}

// tpchWarnMissingIndexes tells, before a run, which RonSQL forms will be
// refused for lack of an index.  It never fails the run.
func (s *Shell) tpchWarnMissingIndexes() {
	if s.mysqlClient == nil {
		return
	}
	missing, err := s.tpchMissingIndexes()
	if err != nil || len(missing) == 0 {
		return
	}
	var required, optional []string
	for _, idx := range missing {
		if idx.Required {
			required = append(required, idx.Name)
		} else {
			optional = append(optional, idx.Name)
		}
	}
	if len(required) > 0 {
		fmt.Println(ui.Warning(fmt.Sprintf(
			"Missing indexes: %s. RonSQL joins only through a key or an ordered index, so the forms that "+
				"join through them are refused (\"No suitable index for join columns\"). Create them with: .bench_tpch indexes",
			strings.Join(required, ", "))))
	}
	if len(optional) > 0 {
		fmt.Println(ui.Info(fmt.Sprintf(
			"Indexes not created: %s. The forms run without them but read more rows (.bench_tpch indexes)",
			strings.Join(optional, ", "))))
	}
	fmt.Println()
}

// tpchWarnIndexesOutsideRules tells, before a run, that the database has an
// index TPC-H does not allow (tpchIndexesOutsideRules): the engines use it,
// so the timings are not those of a run by the rules.  It never fails the
// run and drops nothing.
func (s *Shell) tpchWarnIndexesOutsideRules() {
	if s.mysqlClient == nil {
		return
	}
	existing, err := s.tpchIndexColumns()
	if err != nil {
		return
	}
	for _, idx := range tpchIndexesOutsideRules {
		if !tpchIndexPresent(existing, idx) {
			continue
		}
		fmt.Println(ui.Warning(fmt.Sprintf(
			"An index outside the TPC-H rules is there: %s (%s), %s. RonSQL and the MySQL server use it (%s), so "+
				"the timings are not those of a run by the rules. Drop it with: DROP INDEX %s ON %s.%s",
			idx.Table, idx.Columns, idx.Outside, idx.Why, idx.Name, tpchDatabase, idx.Table)))
		fmt.Println()
	}
}

// tpchWarnNulFilledChars tells when the loaded data has CHAR values filled
// with NUL bytes: what .load_tpch stored before it filled them with spaces
// itself (tpchPadChars).  The MySQL server and RonSQL return such a value
// differently, so no result with a CHAR column compares equal.
func (s *Shell) tpchWarnNulFilledChars() {
	if s.mysqlClient == nil {
		return
	}
	// HEX: a NUL has no weight in the default collation, so a comparison
	// of the text does not see it.
	_, rows, _, err := s.mysqlClient.Query(
		"SELECT COUNT(*) FROM " + tpchDatabase + ".region WHERE HEX(r_name) LIKE '%00'")
	if err != nil || len(rows) == 0 || len(rows[0]) == 0 || tpchCellString(rows[0][0]) == "0" {
		return
	}
	fmt.Println(ui.Warning(
		"The tpch data has CHAR values filled with NUL bytes instead of spaces (loaded by an older .load_tpch). " +
			"The MySQL server and RonSQL return such values differently, so the results will not compare, " +
			"and a condition on a CHAR column may select other rows. Reload the data: .drop_tpch, then .load_tpch"))
	fmt.Println()
}

// tpchPartitionHashComment finds PARTITION_HASH=base:detail:fanout in a
// table comment (NDB_TABLE=..., RONDB-1074).
var tpchPartitionHashComment = regexp.MustCompile(`PARTITION_HASH=([0-9]+):([0-9]+):([0-9]+)`)

// tpchLayoutSQL reads the partitioning of the tpch tables: a row per
// partition of TABLE_NAME, PARTITION_METHOD, PARTITION_EXPRESSION and the
// table's comment.
const tpchLayoutSQL = "SELECT DISTINCT p.TABLE_NAME, p.PARTITION_METHOD, p.PARTITION_EXPRESSION, t.TABLE_COMMENT " +
	"FROM information_schema.PARTITIONS AS p JOIN information_schema.TABLES AS t " +
	"ON t.TABLE_SCHEMA = p.TABLE_SCHEMA AND t.TABLE_NAME = p.TABLE_NAME " +
	"WHERE p.TABLE_SCHEMA = '" + tpchDatabase + "'"

// tpchLayoutsOf returns the layout of each table of tpchPartitionKeys that
// exists, as tpchLayoutDescription takes it: the fanout of a fanout table
// with a base key of one column (PARTITION_HASH=1:d:fanout, fanout > 1),
// 1 for a table partitioned by its column, 0 for any other layout.  rows
// are those of tpchLayoutSQL: KEY and `l_orderkey` for lineitem when
// .load_tpch partitions it by its column, AUTO and NULL for a table
// created without a PARTITION BY clause, which a fanout table is.
func tpchLayoutsOf(rows [][]interface{}) map[string]int {
	layouts := map[string]int{}
	for _, row := range rows {
		if len(row) < 4 {
			continue
		}
		table := strings.ToLower(tpchCellString(row[0]))
		column, partitioned := tpchPartitionKeys[table]
		if !partitioned {
			continue
		}
		if _, seen := layouts[table]; seen {
			continue
		}
		if m := tpchPartitionHashComment.FindStringSubmatch(tpchCellString(row[3])); m != nil {
			fanout, err := strconv.Atoi(m[3])
			if m[1] == "1" && err == nil && fanout > 1 {
				layouts[table] = fanout
				continue
			}
		}
		method := strings.ToUpper(tpchCellString(row[1]))
		expression := strings.ToLower(strings.Trim(strings.TrimSpace(tpchCellString(row[2])), "`"))
		if method == "KEY" && expression == column {
			layouts[table] = 1
		} else {
			layouts[table] = 0
		}
	}
	return layouts
}

// tpchLayouts reads the layout of the tables of tpchPartitionKeys that
// exist (tpchLayoutsOf).
func (s *Shell) tpchLayouts() (map[string]int, error) {
	_, rows, _, err := s.mysqlClient.Query(tpchLayoutSQL)
	if err != nil {
		return nil, err
	}
	return tpchLayoutsOf(rows), nil
}

// tpchLayoutsFor is the layout a .load_tpch with this fanout gives.
func tpchLayoutsFor(fanout int) map[string]int {
	layouts := map[string]int{}
	for table := range tpchPartitionKeys {
		layouts[table] = fanout
	}
	return layouts
}

// tpchLayoutText describes the layout of the tables of tpchPartitionKeys,
// for the heading of a load or of a summary, so that runs on loads of
// other layouts are told apart.  A table missing from layouts is left out.
func tpchLayoutText(layouts map[string]int) string {
	tables := make([]string, 0, len(tpchPartitionKeys))
	for table := range tpchPartitionKeys {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	var parts []string
	for _, table := range tables {
		if fanout, ok := layouts[table]; ok {
			parts = append(parts, tpchLayoutDescription(table, fanout))
		}
	}
	if len(parts) == 0 {
		return "the tpch tables are not loaded"
	}
	return strings.Join(parts, "; ")
}

// tpchNotePartitioning tells when lineitem or partsupp has the partitioning
// of an older .load_tpch (by the whole primary key).  The forms run and
// return the same rows on such tables; the joins into them read every
// partition per key, so the timings are not those of a present load.
func (s *Shell) tpchNotePartitioning() {
	if s.mysqlClient == nil {
		return
	}
	layouts, err := s.tpchLayouts()
	if err != nil {
		return
	}
	var tables, want []string
	for table, fanout := range layouts {
		if fanout == 0 {
			tables = append(tables, table)
		}
	}
	if len(tables) == 0 {
		return
	}
	sort.Strings(tables)
	for _, table := range tables {
		want = append(want, fmt.Sprintf("%s by %s", table, tpchPartitionKeys[table]))
	}
	fmt.Println(ui.Info(fmt.Sprintf(
		"Tables with the partitioning of an older .load_tpch: %s. .load_tpch now partitions %s, so that a join "+
			"into the table reads one partition per key. The forms run on the old tables and return the same rows, "+
			"but the joins from orders to lineitem take longer (Q3, Q10, Q18 and Q21 took 12 to 24%% less time on "+
			"the new layout at scale factor 0.2). "+
			"For the new layout: .load_tpch (it creates these tables again), then .bench_tpch indexes",
		strings.Join(tables, ", "), strings.Join(want, " and "))))
	fmt.Println()
}

// tpchLayoutNote is the layout line of a summary heading, empty when the
// layout cannot be read.  Tables that are not NDB tables have no layout:
// the line names their storage engine (tpchOtherEngine).
func (s *Shell) tpchLayoutNote() string {
	if s.mysqlClient == nil {
		return ""
	}
	if engine := s.tpchOtherEngine(); engine != "" {
		return fmt.Sprintf("Tables: %s, not NDB tables (no layout, no pushed joins)", engine)
	}
	layouts, err := s.tpchLayouts()
	if err != nil {
		return ""
	}
	return "Layout: " + tpchLayoutText(layouts)
}

// tpchPreflight warns, before a run, about what will make it fail or
// change its timings: data that needs a reload, indexes that are missing,
// an index TPC-H does not allow, tables with an older partitioning.  It
// never fails the run.
func (s *Shell) tpchPreflight() {
	s.tpchWarnNulFilledChars()
	s.tpchWarnMissingIndexes()
	s.tpchWarnIndexesOutsideRules()
	s.tpchNotePartitioning()
}

// tpchOutsideFlag is the argument of .bench_tpch indexes that also creates
// the indexes TPC-H does not allow (tpchIndexesOutsideRules).
const tpchOutsideFlag = "--outside"

// tpchIndexesUsage is the form of .bench_tpch indexes.
const tpchIndexesUsage = "usage: .bench_tpch indexes [" + tpchOutsideFlag + "]"

// tpchCreateIndexes creates the extra indexes that are missing: those the
// TPC-H rules allow, and with outside also those they do not allow
// (tpchIndexesOutsideRules), for a run that shows what such an index gives.
// Without outside it says which of those the database has.
func (s *Shell) tpchCreateIndexes(outside bool) error {
	if s.mysqlClient == nil {
		return fmt.Errorf("MySQL not connected. Cannot create indexes.")
	}
	missing, err := s.tpchMissingIndexes()
	if err != nil {
		return fmt.Errorf("cannot read the indexes of the %s database (run .load_tpch first?): %w", tpchDatabase, err)
	}
	wanted := len(tpchExtraIndexes)
	if outside {
		existing, err := s.tpchIndexColumns()
		if err != nil {
			return fmt.Errorf("cannot read the indexes of the %s database: %w", tpchDatabase, err)
		}
		for _, idx := range tpchIndexesOutsideRules {
			wanted++
			if !tpchIndexPresent(existing, idx) {
				missing = append(missing, idx)
			}
		}
	}
	fmt.Println()
	if len(missing) == 0 {
		fmt.Println(ui.Success(fmt.Sprintf("All %d indexes of .bench_tpch are in place", wanted)))
		fmt.Println()
	} else {
		for _, idx := range missing {
			ddl := fmt.Sprintf("CREATE INDEX %s ON %s.%s (%s)", idx.Name, tpchDatabase, idx.Table, idx.Columns)
			fmt.Printf("%s\n   for %s\n", ddl, idx.Why)
			if idx.Outside != "" {
				fmt.Printf("   outside the TPC-H rules: %s\n", idx.Outside)
			}
			_, duration, err := s.mysqlClient.Execute(ddl)
			if err != nil {
				return fmt.Errorf("%s failed: %w", ddl, err)
			}
			fmt.Printf("   done in %v\n", duration.Round(time.Millisecond))
		}
		fmt.Println()
		fmt.Println(ui.Success(fmt.Sprintf("Created %d indexes", len(missing))))
		fmt.Println()
	}
	if !outside {
		s.tpchWarnIndexesOutsideRules()
	}
	return nil
}

// ---- engines for check and verify -------------------------------------

// tpchStatementTimeout bounds one statement of check / verify on the MySQL
// server (the RonSQL side has the REST timeout of the benchmarks).
const tpchStatementTimeout = 30 * time.Minute

func (s *Shell) tpchRDRS() *exec.RDRS {
	host := s.config.RDRSHost
	if host == "" {
		host = s.config.Host
	}
	return exec.NewRDRS(host, s.config.RestPort, s.config.RDRSTLS, s.config.RDRSAPIKey,
		tpchDatabase, APIVersion, "SELECT COUNT(*) FROM region;", ronsqlBenchTimeout())
}

// tpchMySQL connects to the MySQL server for verify; session is the system
// variables the connection sets (tpchMySQLSession).
func (s *Shell) tpchMySQL(session map[string]string) (*exec.MySQL, error) {
	host := s.config.MySQLHost
	if host == "" {
		host = s.config.Host
	}
	return exec.OpenMySQL(context.Background(), exec.MySQLConfig{
		Host: host, Port: s.config.MySQLPort, User: s.mysqlUser, Password: s.mysqlPass,
		TLS: s.config.TLS, Database: tpchDatabase, Session: session,
	})
}

// tpchRonSQLForms lists the forms of a query that run on RonSQL.
func tpchRonSQLForms(q *tpchQuery) []tpchForm {
	var forms []tpchForm
	if q.Original != "" {
		forms = append(forms, tpchFormOriginal)
	}
	if q.Rewritten != "" {
		forms = append(forms, tpchFormRewritten)
	}
	return forms
}

// tpchCheck prepares every RonSQL form without executing it (EXPLAIN): the
// registry's claim of what RonSQL accepts, tested against the server.  It
// catches what the parser and the planner refuse.  RonSQL makes more
// checks when it builds the pushed join (the tables an aggregation reads,
// the operands of a filter over two tables, the size of the aggregation
// program), which EXPLAIN does not reach, and a statement can fail on a
// limit when it runs (a subquery result over 1000 rows): .bench_tpch
// verify runs each statement.  args names the queries to check, none for
// all of them.
func (s *Shell) tpchCheck(args []string) error {
	sel := tpchSelection{}
	show := false
	for _, a := range args {
		if strings.EqualFold(a, tpchShowFlag) {
			show = true
			continue
		}
		isQuery, err := tpchSelectArg(a, true, sel)
		if err != nil {
			return err
		}
		if !isQuery {
			return fmt.Errorf("usage: .bench_tpch check [qN ...] [%s]", tpchShowFlag)
		}
	}
	if s.restClient == nil {
		return fmt.Errorf("REST API not connected. Cannot check the RonSQL forms.")
	}
	if engine := s.tpchOtherEngine(); engine != "" {
		return fmt.Errorf("the tpch tables are %s tables, which RonSQL does not read. Cannot check the RonSQL forms.", engine)
	}
	what := "every RonSQL form of the TPC-H queries"
	if len(sel) > 0 {
		what = "the RonSQL forms of " + sel.labels()
	}
	fmt.Println()
	fmt.Println(ui.Info("Preparing " + what + " (EXPLAIN, nothing executes)"))
	fmt.Println()
	s.tpchPreflight()
	rd := s.tpchRDRS()
	defer rd.Close()
	accepted, refused := 0, 0
	for _, q := range sel.list() {
		forms := tpchRonSQLForms(q)
		if len(forms) == 0 {
			fmt.Printf("  %-5s %-10s %s\n", q.label(), "-", "no RonSQL form in the registry")
			continue
		}
		for _, f := range forms {
			if show {
				tpchPrintSQL(q, f)
			}
			ctx, cancel := context.WithTimeout(context.Background(), ronsqlBenchTimeout())
			_, err := rd.Explain(ctx, q.sqlOf(f))
			cancel()
			if err != nil {
				refused++
				fmt.Printf("  %-5s %-10s %s\n", q.label(), f, ui.Error("REFUSED: "+firstLine(err.Error())))
				continue
			}
			accepted++
			fmt.Printf("  %-5s %-10s %s\n", q.label(), f, "prepares")
		}
	}
	fmt.Println()
	if refused > 0 {
		return fmt.Errorf("RonSQL refused %d of %d statements the registry expects it to run", refused, accepted+refused)
	}
	fmt.Println(ui.Success(fmt.Sprintf("RonSQL prepares all %d statements", accepted)))
	fmt.Println(ui.Info("EXPLAIN stops before the pushed join is built, where RonSQL makes further checks: " +
		".bench_tpch verify runs each statement and compares the result with MySQL"))
	fmt.Println()
	return nil
}

// ---- result comparison ------------------------------------------------

const (
	// A SUM over DECIMAL is a DOUBLE in RonSQL and an exact DECIMAL in
	// MySQL: equal within the relative tolerance.
	tpchRelTolerance = 1e-9
	// RonSQL prints AVG with four decimals, MySQL with six for DECIMAL
	// input: equal within the absolute tolerance.
	tpchAbsTolerance = 1e-4
)

// tpchNumericType reports whether a MySQL column type is compared with
// tolerance; every other type is compared as text.
func tpchNumericType(dbType string) bool {
	switch strings.ToUpper(dbType) {
	case "DECIMAL", "NEWDECIMAL", "DOUBLE", "FLOAT":
		return true
	}
	return false
}

func tpchCellsEqual(a, b exec.Cell, numeric bool) bool {
	if a.Null || b.Null {
		return a.Null && b.Null
	}
	if a.Text == b.Text {
		return true
	}
	if numeric {
		fa, ea := strconv.ParseFloat(a.Text, 64)
		fb, eb := strconv.ParseFloat(b.Text, 64)
		if ea == nil && eb == nil {
			d := math.Abs(fa - fb)
			return d <= tpchAbsTolerance ||
				d <= tpchRelTolerance*math.Max(math.Abs(fa), math.Abs(fb))
		}
	}
	// CHAR columns: a difference in trailing spaces is not a difference.
	return strings.TrimRight(a.Text, " ") == strings.TrimRight(b.Text, " ")
}

func tpchRowsEqual(a, b []exec.Cell, numeric []bool) bool {
	if len(a) != len(b) {
		return false
	}
	for c := range a {
		if !tpchCellsEqual(a[c], b[c], c < len(numeric) && numeric[c]) {
			return false
		}
	}
	return true
}

// tpchVisible writes out the bytes a terminal does not show (a CHAR value
// filled with NUL), so that two rows that differ never print the same.  A
// run of one byte prints once, with its length.
func tpchVisible(text string) string {
	hidden := func(ch byte) bool { return ch < 0x20 || ch == 0x7f }
	first := 0
	for first < len(text) && !hidden(text[first]) {
		first++
	}
	if first == len(text) {
		return text
	}
	var b strings.Builder
	b.WriteString(text[:first])
	for i := first; i < len(text); {
		ch := text[i]
		if !hidden(ch) {
			b.WriteByte(ch)
			i++
			continue
		}
		run := 1
		for i+run < len(text) && text[i+run] == ch {
			run++
		}
		fmt.Fprintf(&b, "\\x%02x", ch)
		if run > 1 {
			fmt.Fprintf(&b, "{%d}", run)
		}
		i += run
	}
	return b.String()
}

func tpchRowText(row []exec.Cell) string {
	parts := make([]string, len(row))
	for i, c := range row {
		if c.Null {
			parts[i] = "NULL"
		} else {
			parts[i] = tpchVisible(c.Text)
		}
	}
	return strings.Join(parts, " | ")
}

// tpchRowKey is the text of the cells compared exactly: rows with another
// key cannot be equal.
func tpchRowKey(row []exec.Cell, numeric []bool) string {
	var b strings.Builder
	for c, cell := range row {
		if c < len(numeric) && numeric[c] {
			continue
		}
		if cell.Null {
			b.WriteString("\x00N")
		} else {
			b.WriteString(strings.TrimRight(cell.Text, " "))
		}
		b.WriteByte('\x01')
	}
	return b.String()
}

// tpchUnmatchedRows pairs the rows of the two results whatever their
// order and returns those left without a partner.
func tpchUnmatchedRows(ref, got [][]exec.Cell, numeric []bool) (onlyRef, onlyGot [][]exec.Cell) {
	byKey := map[string][]int{}
	for i, row := range ref {
		k := tpchRowKey(row, numeric)
		byKey[k] = append(byKey[k], i)
	}
	used := make([]bool, len(ref))
	for _, row := range got {
		k := tpchRowKey(row, numeric)
		found := false
		for _, i := range byKey[k] {
			if !used[i] && tpchRowsEqual(ref[i], row, numeric) {
				used[i] = true
				found = true
				break
			}
		}
		if !found {
			onlyGot = append(onlyGot, row)
		}
	}
	for i, row := range ref {
		if !used[i] {
			onlyRef = append(onlyRef, row)
		}
	}
	return onlyRef, onlyGot
}

// tpchHasOrderBy reports whether the statement ends in an ORDER BY of its
// own (one in a CTE body or a subquery does not order the result).
func tpchHasOrderBy(sql string) bool {
	var top strings.Builder
	depth := 0
	inString := false
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		switch {
		case inString:
			if ch == '\'' {
				inString = false
			}
		case ch == '\'':
			inString = true
		case ch == '(':
			depth++
		case ch == ')':
			depth--
			top.WriteByte(' ')
		case depth == 0:
			top.WriteByte(ch)
		}
	}
	fields := strings.Fields(strings.ToUpper(top.String()))
	for i := 0; i+1 < len(fields); i++ {
		if fields[i] == "ORDER" && fields[i+1] == "BY" {
			return true
		}
	}
	return false
}

// tpchCompare compares the MySQL result (ref, which has the column types)
// with the RonSQL result.  It returns a verdict line and, when the results
// differ, a few of the rows that do.
func tpchCompare(ref, got *exec.Result, ordered bool) (equal bool, verdict string, detail []string) {
	numeric := make([]bool, len(ref.Columns))
	for c := range numeric {
		numeric[c] = c < len(ref.Types) && tpchNumericType(ref.Types[c])
	}
	if len(ref.Rows) != len(got.Rows) {
		verdict = fmt.Sprintf("row count: MySQL %d, RonSQL %d", len(ref.Rows), len(got.Rows))
	} else if len(ref.Rows) == 0 {
		return true, "0 rows on both engines", nil
	} else if len(ref.Columns) != len(got.Columns) {
		verdict = fmt.Sprintf("column count: MySQL %d, RonSQL %d", len(ref.Columns), len(got.Columns))
		return false, verdict, nil
	}
	names := ""
	if len(got.Columns) == len(ref.Columns) &&
		strings.Join(ref.Columns, "\x00") != strings.Join(got.Columns, "\x00") {
		names = "; output names differ"
	}
	if verdict == "" && ordered {
		inOrder := true
		for i := range ref.Rows {
			if !tpchRowsEqual(ref.Rows[i], got.Rows[i], numeric) {
				inOrder = false
				break
			}
		}
		if inOrder {
			return true, fmt.Sprintf("%d rows, same order%s", len(ref.Rows), names), nil
		}
	}
	onlyRef, onlyGot := tpchUnmatchedRows(ref.Rows, got.Rows, numeric)
	if len(onlyRef) == 0 && len(onlyGot) == 0 {
		if ordered {
			return true, fmt.Sprintf("%d rows, same rows in another order (ties in ORDER BY?)%s",
				len(ref.Rows), names), nil
		}
		return true, fmt.Sprintf("%d rows%s", len(ref.Rows), names), nil
	}
	if verdict == "" {
		verdict = fmt.Sprintf("%d rows only in MySQL, %d only in RonSQL", len(onlyRef), len(onlyGot))
	}
	const shown = 3
	for i, row := range onlyRef {
		if i == shown {
			break
		}
		detail = append(detail, "MySQL : "+tpchRowText(row))
	}
	for i, row := range onlyGot {
		if i == shown {
			break
		}
		detail = append(detail, "RonSQL: "+tpchRowText(row))
	}
	return false, verdict, detail
}

// tpchVerify runs the selected RonSQL forms once on both engines and
// compares the results: the same statement must give the same answer.
// args names queries and a form, in any order: every query and both forms
// when it names none.  With the show flag each statement is printed before
// it runs; with the straight flag the MySQL server joins in the order of
// the statement.
func (s *Shell) tpchVerify(args []string) error {
	sel := tpchSelection{}
	forms := map[tpchForm]bool{}
	show, straight, joinAgg := false, false, false
	for _, a := range args {
		if strings.EqualFold(a, "all") {
			continue
		}
		if strings.EqualFold(a, tpchShowFlag) {
			show = true
			continue
		}
		if tpchIsStraightFlag(a) {
			straight = true
			continue
		}
		if on, isFlag, err := tpchJoinAggArg(a); isFlag {
			if err != nil {
				return err
			}
			joinAgg = on
			continue
		}
		if f, ok := parseTPCHForm(a); ok && f != tpchFormOfficial {
			forms[f] = true
			continue
		}
		isQuery, err := tpchSelectArg(a, true, sel)
		if err != nil {
			return err
		}
		if !isQuery {
			return fmt.Errorf("usage: .bench_tpch verify [qN ...] [original | rewritten] [%s] [%s] [%s]",
				tpchShowFlag, tpchStraightFlag, tpchJoinAggFlag)
		}
	}
	// wanted names the forms asked for, in a message about a query that
	// has none of them.
	wanted := "RonSQL"
	if len(forms) == 1 {
		for f := range forms {
			wanted = f.String()
		}
	} else {
		forms = map[tpchForm]bool{tpchFormOriginal: true, tpchFormRewritten: true}
	}
	if s.restClient == nil {
		return fmt.Errorf("REST API not connected. Cannot verify the RonSQL forms.")
	}
	if s.mysqlClient == nil {
		return fmt.Errorf("MySQL not connected. Verification compares RonSQL with the MySQL server.")
	}
	if engine := s.tpchOtherEngine(); engine != "" {
		return fmt.Errorf("the tpch tables are %s tables, which RonSQL does not read. Cannot verify the RonSQL forms.", engine)
	}
	session, err := s.tpchMySQLSession(joinAgg)
	if err != nil {
		return err
	}
	my, err := s.tpchMySQL(session)
	if err != nil {
		return fmt.Errorf("mysql: %w", err)
	}
	defer my.Close()
	rd := s.tpchRDRS()
	defer rd.Close()

	fmt.Println()
	fmt.Println(ui.Info("Running each RonSQL form once on RonSQL and on the MySQL server, comparing the results"))
	fmt.Println(ui.Info(fmt.Sprintf("Numbers of DECIMAL / DOUBLE columns compare equal within %g relative or %g absolute",
		tpchRelTolerance, tpchAbsTolerance)))
	if straight {
		fmt.Println(ui.Info("The MySQL server runs every SELECT as SELECT STRAIGHT_JOIN: the join order of the statement"))
	}
	fmt.Println(ui.Info(tpchJoinAggNote(session)))
	fmt.Println()
	s.tpchPreflight()
	matched, failed := 0, 0
	for _, q := range sel.list() {
		ran := false
		for _, f := range tpchRonSQLForms(q) {
			if !forms[f] {
				continue
			}
			ran = true
			sql := q.sqlOf(f)
			if show {
				tpchPrintSQL(q, f)
			}
			ctx, cancel := context.WithTimeout(context.Background(), ronsqlBenchTimeout())
			ron := rd.Query(ctx, sql)
			cancel()
			if ron.Outcome != exec.OK {
				failed++
				fmt.Printf("  %-5s %-10s %s\n", q.label(), f,
					ui.Error(fmt.Sprintf("RonSQL %s: %s", ron.Outcome, firstLine(ron.Message))))
				continue
			}
			mysqlSQL := sql
			if straight {
				mysqlSQL = tpchStraightJoin(sql)
			}
			ctx, cancel = context.WithTimeout(context.Background(), tpchStatementTimeout)
			ref := my.Query(ctx, mysqlSQL)
			cancel()
			if ref.Outcome != exec.OK {
				failed++
				fmt.Printf("  %-5s %-10s %s\n", q.label(), f,
					ui.Error(fmt.Sprintf("MySQL %s: %s", ref.Outcome, firstLine(ref.Message))))
				continue
			}
			equal, verdict, detail := tpchCompare(ref.Result, ron.Result, tpchHasOrderBy(sql))
			timing := fmt.Sprintf("RonSQL %s, MySQL %s",
				formatLatency(ron.Result.Latency), formatLatency(ref.Result.Latency))
			if equal {
				matched++
				fmt.Printf("  %-5s %-10s MATCH  %s (%s)\n", q.label(), f, verdict, timing)
				continue
			}
			failed++
			fmt.Printf("  %-5s %-10s %s (%s)\n", q.label(), f, ui.Error("DIFFER "+verdict), timing)
			for _, line := range detail {
				fmt.Printf("        %s\n", line)
			}
		}
		if !ran && len(sel) > 0 {
			fmt.Printf("  %-5s %-10s no such form (.bench_tpch show %s says why)\n", q.label(), wanted, q.label())
		}
	}
	fmt.Println()
	if failed > 0 {
		return fmt.Errorf("%d of %d statements failed or differ between RonSQL and MySQL", failed, matched+failed)
	}
	if matched == 0 {
		return fmt.Errorf("nothing was verified: %s has no %s form", sel.labels(), wanted)
	}
	fmt.Println(ui.Success(fmt.Sprintf("RonSQL and MySQL agree on all %d statements", matched)))
	fmt.Println()
	return nil
}

// ---- benchmark phases -------------------------------------------------

type tpchRunOpts struct {
	threads  int
	requests int
	ronsql   bool
	mysql    bool
	// queries is the queries to run, every query when empty.
	queries tpchSelection
	// showSQL prints each statement before it runs.
	showSQL bool
	// straight makes the MySQL server join in the order of the statement
	// (tpchStraightJoin).
	straight bool
	// joinAgg asks for tpchJoinAggVar = ON on the MySQL side; mysqlSession
	// is what its connections set for that (tpchMySQLSession).
	joinAgg      bool
	mysqlSession map[string]string
	// layout is the layout line of the summary heading (tpchLayoutNote),
	// read when the run starts.
	layout string
	// otherEngine is the storage engine of the tpch tables when it is not
	// NDB (tpchOtherEngine): RonSQL does not read such tables, and a run on
	// them has no DBSPJ counters to read.
	otherEngine string
}

// parseTPCHRunArgs reads "[qN ...] [T] [N] [ronsql|mysql|both] [--show]
// [--straight] [--join-pushdown-aggregate]".
// The queries, the engine and the flags may stand anywhere; of the numbers
// the first is the threads.  A query takes its q here: a bare number is a
// count.  engineGiven says that the arguments name an engine.
func parseTPCHRunArgs(args []string) (o tpchRunOpts, engineGiven bool, err error) {
	o = tpchRunOpts{threads: tpchDefaultThreads, requests: tpchDefaultRequests,
		ronsql: true, mysql: true, queries: tpchSelection{}}
	numbers := 0
	for _, a := range args {
		if tpchIsStraightFlag(a) {
			o.straight = true
			continue
		}
		if on, isFlag, err := tpchJoinAggArg(a); isFlag {
			if err != nil {
				return o, engineGiven, err
			}
			o.joinAgg = on
			continue
		}
		switch strings.ToLower(a) {
		case "both":
			o.ronsql, o.mysql, engineGiven = true, true, true
			continue
		case "ronsql":
			o.ronsql, o.mysql, engineGiven = true, false, true
			continue
		case "mysql", "sql":
			o.ronsql, o.mysql, engineGiven = false, true, true
			continue
		case tpchShowFlag:
			o.showSQL = true
			continue
		}
		isQuery, err := tpchSelectArg(a, false, o.queries)
		if err != nil {
			return o, engineGiven, err
		}
		if isQuery {
			continue
		}
		n, err := strconv.Atoi(a)
		if err != nil || n <= 0 {
			return o, engineGiven, fmt.Errorf(
				"invalid argument: %s (a query qN, threads, requests, ronsql | mysql | both, %s, %s or %s)",
				a, tpchShowFlag, tpchStraightFlag, tpchJoinAggFlag)
		}
		switch numbers {
		case 0:
			o.threads = n
		case 1:
			o.requests = n
		default:
			return o, engineGiven, fmt.Errorf("too many numbers: %s (threads and requests only)", a)
		}
		numbers++
	}
	return o, engineGiven, nil
}

// parseTPCHRunOpts reads the arguments of a run (parseTPCHRunArgs) and
// drops an engine that is not connected.  mysqlOnly is the official phase,
// which RonSQL does not run.
func (s *Shell) parseTPCHRunOpts(args []string, mysqlOnly bool) (tpchRunOpts, error) {
	o, engineGiven, err := parseTPCHRunArgs(args)
	if err != nil {
		return o, err
	}
	if mysqlOnly {
		o.ronsql, o.mysql = false, true
	}
	o.otherEngine = s.tpchOtherEngine()
	if o.ronsql && o.otherEngine != "" {
		if engineGiven {
			return o, fmt.Errorf("the tpch tables are %s tables, which RonSQL does not read. Cannot run the RonSQL side.",
				o.otherEngine)
		}
		fmt.Println(ui.Warning(fmt.Sprintf(
			"The tpch tables are %s tables, which RonSQL does not read: running the MySQL side only", o.otherEngine)))
		o.ronsql = false
	}
	if o.ronsql && s.restClient == nil {
		if engineGiven {
			return o, fmt.Errorf("REST API not connected. Cannot run the RonSQL side.")
		}
		fmt.Println(ui.Warning("REST API not connected: running the MySQL side only"))
		o.ronsql = false
	}
	if o.mysql && s.mysqlClient == nil {
		if engineGiven || mysqlOnly {
			return o, fmt.Errorf("MySQL not connected. Cannot run the MySQL side.")
		}
		fmt.Println(ui.Warning("MySQL not connected: running the RonSQL side only"))
		o.mysql = false
	}
	if !o.ronsql && !o.mysql {
		return o, fmt.Errorf("neither the REST API nor MySQL is connected")
	}
	if o.straight && !o.mysql {
		return o, fmt.Errorf("%s forces the join order on the MySQL server, which this run does not use", tpchStraightFlag)
	}
	if o.joinAgg && !o.mysql {
		return o, fmt.Errorf("%s sets a variable of the MySQL server, which this run does not use", tpchJoinAggFlag)
	}
	if o.mysql {
		if o.mysqlSession, err = s.tpchMySQLSession(o.joinAgg); err != nil {
			return o, err
		}
	}
	return o, nil
}

// tpchSides is what one statement gave on the engines that ran it: the
// figures, the error and the DBSPJ counters of each.
type tpchSides struct {
	ronsql    *benchRunStats
	ronsqlErr error
	ronsqlSPJ *tpchSPJRun
	mysql     *benchRunStats
	mysqlErr  error
	mysqlSPJ  *tpchSPJRun
}

// tpchResult is one line of a summary: one form of one query on the
// engines that ran it.
type tpchResult struct {
	query *tpchQuery
	form  tpchForm
	tpchSides
}

// tpchSPJSentCounters are the DBSPJ counters of ndbinfo.counters that
// count the fragment scans the pushed joins start: a scan of one fragment
// for each SCAN_FRAGREQ that DBSPJ sends to a DBLQH (scanFrag_send).  For
// a batch of parent rows a child scan starts one on each fragment its
// keys reach: into a table partitioned by the join key the fragment of
// each key, into a fanout table the fanout fragments of each key, into a
// table partitioned by its whole primary key every fragment.
var tpchSPJSentCounters = []string{"LOCAL_RANGE_SCANS_SENT", "REMOTE_RANGE_SCANS_SENT", "LOCAL_TABLE_SCANS_SENT"}

// tpchSPJCounterSQL reads the DBSPJ counters, summed over the data nodes
// and the block instances.
const tpchSPJCounterSQL = "SELECT counter_name, SUM(val) FROM ndbinfo.counters " +
	"WHERE block_name = 'DBSPJ' GROUP BY counter_name"

// tpchSPJRun is what the DBSPJ blocks counted during the timed requests of
// one run, per request.  The counters are those of the whole cluster: a
// run alone on the cluster has only its own in them.
type tpchSPJRun struct {
	perRequest map[string]float64
	err        error
}

// tpchSPJCounts reads tpchSPJCounterSQL into counter name to value.
func tpchSPJCounts(rows [][]interface{}) map[string]int64 {
	counts := map[string]int64{}
	for _, row := range rows {
		if len(row) < 2 {
			continue
		}
		v, err := strconv.ParseInt(tpchCellString(row[1]), 10, 64)
		if err != nil {
			continue
		}
		counts[strings.ToUpper(tpchCellString(row[0]))] = v
	}
	return counts
}

// set fills the run from the counters before and after it and the requests
// it sent.
func (r *tpchSPJRun) set(before, after map[string]int64, requests int64) {
	r.perRequest = map[string]float64{}
	if requests <= 0 {
		return
	}
	for name, v := range after {
		if delta := v - before[name]; delta > 0 {
			r.perRequest[name] = float64(delta) / float64(requests)
		}
	}
}

// fragScans returns the fragment scans DBSPJ started per request
// (tpchSPJSentCounters); false when the counters were not read.
func (r *tpchSPJRun) fragScans() (float64, bool) {
	if r == nil || r.err != nil || r.perRequest == nil {
		return 0, false
	}
	sum := 0.0
	for _, name := range tpchSPJSentCounters {
		sum += r.perRequest[name]
	}
	return sum, true
}

// text is the counters line of a run: the fragment scans started, then
// every DBSPJ counter that moved, per request.
func (r *tpchSPJRun) text() string {
	if r == nil {
		return ""
	}
	if r.err != nil {
		return "DBSPJ counters not read: " + firstLine(r.err.Error())
	}
	scans, _ := r.fragScans()
	names := make([]string, 0, len(r.perRequest))
	for name := range r.perRequest {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := []string{fmt.Sprintf("%.1f fragment scans started", scans)}
	for _, name := range names {
		parts = append(parts, fmt.Sprintf("%s %.1f", name, r.perRequest[name]))
	}
	return "DBSPJ per request: " + strings.Join(parts, ", ")
}

// tpchSPJProbe returns a TimedRunProbe that puts into run the DBSPJ
// counters of the timed requests (ndbinfo.counters through the MySQL
// connection).
func (s *Shell) tpchSPJProbe(run *tpchSPJRun) func() func(int64) {
	read := func() (map[string]int64, error) {
		_, rows, _, err := s.mysqlClient.Query(tpchSPJCounterSQL)
		if err != nil {
			return nil, err
		}
		return tpchSPJCounts(rows), nil
	}
	return func() func(int64) {
		before, err := read()
		if err != nil {
			run.err = err
			return func(int64) {}
		}
		return func(requests int64) {
			after, err := read()
			if err != nil {
				run.err = err
				return
			}
			run.set(before, after, requests)
		}
	}
}

// tpchRunForm benchmarks one form on the selected engines.
func (s *Shell) tpchRunForm(q *tpchQuery, f tpchForm, o tpchRunOpts) tpchResult {
	res := tpchResult{query: q, form: f}
	if o.showSQL {
		tpchPrintSQL(q, f)
	}
	res.tpchSides = s.tpchRunSides(q.benchEntry(f), o.ronsql && f != tpchFormOfficial, o)
	return res
}

// tpchRunSides benchmarks one statement on RonSQL when runRonSQL and on
// the MySQL server when o.mysql, with the MySQL settings of o.  With the
// MySQL connection it also reads the DBSPJ counters of each run.
func (s *Shell) tpchRunSides(entry *RonSQLBenchQuery, runRonSQL bool, o tpchRunOpts) tpchSides {
	var res tpchSides
	if runRonSQL {
		onRonSQL := *entry
		if s.mysqlClient != nil {
			res.ronsqlSPJ = &tpchSPJRun{}
			onRonSQL.TimedRunProbe = s.tpchSPJProbe(res.ronsqlSPJ)
		}
		res.ronsql, res.ronsqlErr = s.benchRonSQLQuery(&onRonSQL, o.threads, o.requests)
		if res.ronsqlErr != nil {
			fmt.Println(ui.Error(fmt.Sprintf("RonSQL %s failed: %v", entry.Name, res.ronsqlErr)))
		} else if res.ronsqlSPJ != nil {
			fmt.Println(ui.Info(res.ronsqlSPJ.text()))
			fmt.Println()
		}
	}
	if o.mysql {
		onMySQL := *entry
		onMySQL.MySQLSession = o.mysqlSession
		if o.straight {
			onMySQL.SQL = tpchStraightJoin(entry.SQL)
			onMySQL.Description += ", join order forced with STRAIGHT_JOIN"
		}
		if o.joinAgg {
			onMySQL.Description += fmt.Sprintf(", %s = ON", tpchJoinAggVar)
		}
		if o.otherEngine == "" {
			res.mysqlSPJ = &tpchSPJRun{}
			onMySQL.TimedRunProbe = s.tpchSPJProbe(res.mysqlSPJ)
		}
		res.mysql, res.mysqlErr = s.benchSQLQuery(&onMySQL, o.threads, o.requests)
		if res.mysqlErr != nil {
			fmt.Println(ui.Error(fmt.Sprintf("MySQL %s failed: %v", entry.Name, res.mysqlErr)))
		} else if res.mysqlSPJ != nil {
			fmt.Println(ui.Info(res.mysqlSPJ.text()))
			fmt.Println()
		}
	}
	return res
}

// tpchFragColumn renders the fragment scans per request of one engine's
// run: "-" when it did not run or the counters were not read.
func tpchFragColumn(spj *tpchSPJRun, stats *benchRunStats, err error, ran bool) string {
	if !ran || !tpchSideOK(stats, err) {
		return "-"
	}
	scans, ok := spj.fragScans()
	if !ok {
		return "-"
	}
	return fmt.Sprintf("%.1f", scans)
}

// tpchSideColumns renders the average and p95 of one engine's run.
func tpchSideColumns(stats *benchRunStats, err error, ran bool) (avg, p95 string) {
	switch {
	case !ran:
		return "-", "-"
	case err != nil || stats == nil:
		return "failed", "-"
	case stats.Requests == 0:
		return "no result", "-"
	}
	return formatLatency(stats.Avg), formatLatency(stats.P95)
}

func tpchSideOK(stats *benchRunStats, err error) bool {
	return err == nil && stats != nil && stats.Requests > 0
}

// tpchPrintSummary prints one table over the results of a phase.
func tpchPrintSummary(title string, results []tpchResult, o tpchRunOpts) {
	if len(results) == 0 {
		return
	}
	fmt.Println()
	fmt.Println(ui.Info(fmt.Sprintf("%s (%d threads x %d requests, average and p95 latency)",
		title, o.threads, o.requests)))
	if o.straight && o.mysql {
		fmt.Println(ui.Info("MySQL ran every SELECT as SELECT STRAIGHT_JOIN: the join order of the statement, as on RonSQL"))
	}
	if o.mysql {
		fmt.Println(ui.Info(tpchJoinAggNote(o.mysqlSession)))
	}
	if o.layout != "" {
		fmt.Println(ui.Info(o.layout))
	}
	if o.otherEngine == "" {
		fmt.Println(ui.Info("frags: the fragment scans the pushed joins started per request " +
			"(DBSPJ LOCAL_RANGE_SCANS_SENT + REMOTE_RANGE_SCANS_SENT + LOCAL_TABLE_SCANS_SENT in ndbinfo.counters, " +
			"the whole cluster during the timed requests)"))
	}
	fmt.Println()
	fmt.Printf("  %-5s %-10s %12s %12s %8s %12s %12s %8s  %-11s %s\n",
		"query", "form", "RonSQL avg", "RonSQL p95", "frags", "MySQL avg", "MySQL p95", "frags", "rows R/M", "RonSQL vs MySQL")
	for _, r := range results {
		ronRan := o.ronsql && r.form != tpchFormOfficial
		ronAvg, ronP95 := tpchSideColumns(r.ronsql, r.ronsqlErr, ronRan)
		myAvg, myP95 := tpchSideColumns(r.mysql, r.mysqlErr, o.mysql)
		ronFrags := tpchFragColumn(r.ronsqlSPJ, r.ronsql, r.ronsqlErr, ronRan)
		myFrags := tpchFragColumn(r.mysqlSPJ, r.mysql, r.mysqlErr, o.mysql)
		rows, verdict := "-", ""
		ronOK := ronRan && tpchSideOK(r.ronsql, r.ronsqlErr)
		myOK := o.mysql && tpchSideOK(r.mysql, r.mysqlErr)
		switch {
		case ronOK && myOK:
			rows = fmt.Sprintf("%d/%d", r.ronsql.WarmupRows, r.mysql.WarmupRows)
			if r.ronsql.Avg > 0 && r.mysql.Avg > 0 {
				ratio := float64(r.mysql.Avg) / float64(r.ronsql.Avg)
				if ratio >= 1 {
					verdict = fmt.Sprintf("%.2fx faster", ratio)
				} else {
					verdict = fmt.Sprintf("%.2fx slower", 1/ratio)
				}
			}
			if r.ronsql.WarmupRows != r.mysql.WarmupRows {
				verdict += "  ROW COUNTS DIFFER"
			}
		case ronOK:
			rows = fmt.Sprintf("%d/-", r.ronsql.WarmupRows)
		case myOK:
			rows = fmt.Sprintf("-/%d", r.mysql.WarmupRows)
		}
		if ronRan && r.ronsql != nil && r.ronsql.Errors > 0 {
			verdict += fmt.Sprintf("  (%d RonSQL errors)", r.ronsql.Errors)
		}
		if o.mysql && r.mysql != nil && r.mysql.Errors > 0 {
			verdict += fmt.Sprintf("  (%d MySQL errors)", r.mysql.Errors)
		}
		fmt.Printf("  %-5s %-10s %12s %12s %8s %12s %12s %8s  %-11s %s\n",
			r.query.label(), r.form, ronAvg, ronP95, ronFrags, myAvg, myP95, myFrags, rows, strings.TrimSpace(verdict))
	}
	for _, r := range results {
		if r.ronsqlErr != nil {
			fmt.Printf("  %s %s on RonSQL: %s\n", r.query.label(), r.form, firstLine(r.ronsqlErr.Error()))
		}
		if r.mysqlErr != nil {
			fmt.Printf("  %s %s on MySQL: %s\n", r.query.label(), r.form, firstLine(r.mysqlErr.Error()))
		}
	}
	fmt.Println()
}

// tpchFailures counts the runs of a phase that failed outright.
func tpchFailures(results []tpchResult) int {
	n := 0
	for _, r := range results {
		if r.ronsqlErr != nil {
			n++
		}
		if r.mysqlErr != nil {
			n++
		}
	}
	return n
}

// tpchRunPhase benchmarks one form of every selected query that has it.
func (s *Shell) tpchRunPhase(f tpchForm, o tpchRunOpts) []tpchResult {
	var results []tpchResult
	var skipped []string
	for _, q := range o.queries.list() {
		if q.sqlOf(f) == "" {
			skipped = append(skipped, q.label())
			continue
		}
		results = append(results, s.tpchRunForm(q, f, o))
	}
	if len(skipped) > 0 {
		fmt.Println(ui.Info(fmt.Sprintf("No %s form: %s (.bench_tpch show <qN> says why)", f, strings.Join(skipped, " "))))
	}
	return results
}

// tpchBenchPhases implements .bench_tpch original | rewritten | official | all.
func (s *Shell) tpchBenchPhases(phase string, o tpchRunOpts) error {
	if o.ronsql && phase != "official" {
		s.tpchPreflight()
	}
	o.layout = s.tpchLayoutNote()
	failures := 0
	run := func(f tpchForm, title string) {
		results := s.tpchRunPhase(f, o)
		tpchPrintSummary(title, results, o)
		failures += tpchFailures(results)
	}
	switch phase {
	case "original":
		run(tpchFormOriginal, "TPC-H phase 1: the queries RonSQL runs in their original form")
	case "rewritten":
		run(tpchFormRewritten, "TPC-H phase 2: the rewritten queries")
	case "official":
		run(tpchFormOfficial, "TPC-H official formulations on the MySQL server")
	default: // all
		// Both summaries again at the end: the per-query reports of the
		// second phase scroll the first one away.
		first := s.tpchRunPhase(tpchFormOriginal, o)
		tpchPrintSummary("TPC-H phase 1: the queries RonSQL runs in their original form", first, o)
		second := s.tpchRunPhase(tpchFormRewritten, o)
		tpchPrintSummary("TPC-H phase 1: the queries RonSQL runs in their original form", first, o)
		tpchPrintSummary("TPC-H phase 2: the rewritten queries", second, o)
		failures = tpchFailures(first) + tpchFailures(second)
	}
	if failures > 0 {
		return fmt.Errorf("%d benchmark runs failed", failures)
	}
	return nil
}

// tpchBenchQueries implements .bench_tpch <qN> ...: every form of the
// selected queries, the official one on the MySQL server.
// tpchFileUsage is the form of .bench_tpch that takes a file.
const tpchFileUsage = "usage: .bench_tpch @<file> [T] [N] [engine]"

// tpchRonSQLHints matches the RonSQL statement hints a statement starts
// with, which the MySQL server does not parse.
var tpchRonSQLHints = regexp.MustCompile(
	`(?is)^((?:\s*(?:FRAGS_PER_WORKER|PARALLEL_SCANS|DYN_FIRST_MATCH)\s*=\s*\d+)+)\s+(.*)$`)

// tpchSplitRonSQLHints returns the RonSQL statement hints a statement
// starts with (FRAGS_PER_WORKER = n, PARALLEL_SCANS = n,
// DYN_FIRST_MATCH = 0|1) and the statement without them, which is what the
// MySQL server takes.
func tpchSplitRonSQLHints(sql string) (hints, statement string) {
	m := tpchRonSQLHints.FindStringSubmatch(sql)
	if m == nil {
		return "", sql
	}
	return strings.TrimSpace(m[1]), m[2]
}

// tpchBenchFile runs the one statement a file holds as a form of a query is
// run: on RonSQL and on the MySQL server, with the warmup request, the
// loop, the figures and the DBSPJ counters of a run.  It is for a statement
// that is no form of the registry, a rewrite to try.  RonSQL gets the
// statement as written; the MySQL server gets it without the RonSQL hints
// it starts with.  (.bench_ronsql @<file> runs a file on RonSQL only, in a
// database of choice.)
func (s *Shell) tpchBenchFile(path string, args []string) error {
	if path == "" {
		return fmt.Errorf("%s", tpchFileUsage)
	}
	o, err := s.parseTPCHRunOpts(args, false)
	if err != nil {
		return err
	}
	if len(o.queries) > 0 {
		return fmt.Errorf("a file runs alone, without %s\n%s", o.queries.labels(), tpchFileUsage)
	}
	entry, err := ronsqlBenchFileQuery(path, tpchDatabase)
	if err != nil {
		return err
	}
	fmt.Println()
	fmt.Println(strings.TrimSpace(entry.SQL))
	entry.RonSQLPrefix, entry.SQL = tpchSplitRonSQLHints(entry.SQL)
	entry.QuietSQL = true
	if o.ronsql {
		s.tpchPreflight()
	}
	sides := s.tpchRunSides(entry, o.ronsql, o)

	fmt.Println(ui.Info(fmt.Sprintf("%s: %d threads x %d requests, average and p95 latency",
		entry.Name, o.threads, o.requests)))
	if sides.ronsql != nil {
		fmt.Printf("  RonSQL  %10s  %10s  %d rows\n", formatLatency(sides.ronsql.Avg),
			formatLatency(sides.ronsql.P95), sides.ronsql.WarmupRows)
	}
	if sides.mysql != nil {
		fmt.Printf("  MySQL   %10s  %10s  %d rows\n", formatLatency(sides.mysql.Avg),
			formatLatency(sides.mysql.P95), sides.mysql.WarmupRows)
	}
	fmt.Println()
	if sides.ronsqlErr != nil || sides.mysqlErr != nil {
		return fmt.Errorf("the run of %s failed", path)
	}
	return nil
}

func (s *Shell) tpchBenchQueries(o tpchRunOpts) error {
	if o.ronsql {
		s.tpchPreflight()
	}
	o.layout = s.tpchLayoutNote()
	queries := o.queries.list()
	var results []tpchResult
	for _, q := range queries {
		forms := tpchRonSQLForms(q)
		if len(forms) == 0 {
			fmt.Println(ui.Info(fmt.Sprintf("%s has no RonSQL form (.bench_tpch show %s says why)", q.label(), q.label())))
		}
		for _, f := range forms {
			results = append(results, s.tpchRunForm(q, f, o))
		}
		if o.mysql {
			results = append(results, s.tpchRunForm(q, tpchFormOfficial, o))
		}
	}
	title := "TPC-H, every form of " + o.queries.labels()
	if len(queries) == 1 {
		title = fmt.Sprintf("TPC-H Q%d %s", queries[0].Num, queries[0].Title)
	}
	tpchPrintSummary(title, results, o)
	if n := tpchFailures(results); n > 0 {
		return fmt.Errorf("%d benchmark runs failed", n)
	}
	return nil
}
