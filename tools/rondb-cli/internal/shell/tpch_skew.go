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

// .bench_tpch skew: the case fanout tables were made for (RONDB-1074,
// storage/ndb/docs/partition_hash_fanout_join_plan.md, phase F7).  A scan
// reads the thousands of rows of one key to keep hundreds of them, and
// must answer in a few milliseconds.  In a table partitioned by that key
// one fragment, so one LDM thread, reads them all; in a fanout table on
// it Z fragments read a share each, in parallel.
//
// On the TPC-H data the key is the nation of a customer: a nation has
// 6000 customers at scale factor 1, and the filter of the queries
// (c_mktsegment = 'BUILDING' AND c_acctbal > 5000.00) keeps about one in
// eleven of them.  customer is keyed by c_custkey, so the benchmark
// copies it into customer_nation, keyed by (c_nationkey, c_custkey), and
// creates that table again in each layout it compares:
//
//   key  partitioned by c_nationkey: a nation in one fragment
//   zN   a fanout table on c_nationkey (PARTITION_HASH=1:1:N): a nation
//        in N fragments, a scan of it pruned to those N
//   pk   partitioned by the whole primary key: a nation in every
//        fragment, a scan of it reads every fragment
//
// The queries read one nation each: as a single-table scan on the nation
// key, and as the child of a pushed join from one supplier to the
// customers of its nation (ON c.c_nationkey = s.s_nationkey, as in Q5 and
// Q7), aggregated and as rows.  The summary gives each query in each
// layout, with the latency against the key layout.

import (
	"fmt"
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/chzyer/readline"
	"github.com/logicalclocks/rondb/tools/rondb-cli/internal/ui"
)

const (
	benchCatTPCHSkew = "tpch_skew"
	tpchSkewTable    = "customer_nation"
	// The queries take milliseconds, not the seconds of the 22 queries.
	tpchSkewDefaultRequests = 100
	// Rows of customer a statement copies into customer_nation.
	tpchSkewCopyChunk = 10000
	// tpchSkewFilter keeps about one customer in eleven: a market segment
	// of five, and a balance above 5000 of one from -999.99 to 9999.99.
	tpchSkewFilter = "c_mktsegment = 'BUILDING' AND c_acctbal > 5000.00"
	// tpchSkewJoinFilter is tpchSkewFilter on the alias c of the joins.
	tpchSkewJoinFilter = "c.c_mktsegment = 'BUILDING' AND c.c_acctbal > 5000.00"
)

// tpchSkewColumns are the columns of customer_nation, in its order: those
// of customer, with the primary key first.
const tpchSkewColumns = "c_nationkey, c_custkey, c_name, c_address, c_phone, c_acctbal, c_mktsegment, c_comment"

// tpchSkewDDL is customer keyed by its nation first.  The layout adds the
// partitioning (tpchSkewLayout.ddl).
//
// NDB orders the primary-key columns of a table by their position in the
// table, not by PRIMARY KEY (...), and PARTITION_HASH=1:1:N takes the
// first of them as the base key.  c_nationkey is therefore the first
// column: after c_custkey it would make c_custkey the base key, and the
// rows of a nation would sit in one fragment in layout zN for N equal to
// the partition count.
const tpchSkewDDL = `CREATE TABLE tpch.customer_nation (
		c_nationkey INT NOT NULL,
		c_custkey INT NOT NULL,
		c_name VARCHAR(25) NOT NULL,
		c_address VARCHAR(40) NOT NULL,
		c_phone CHAR(15) NOT NULL,
		c_acctbal DECIMAL(15,2) NOT NULL,
		c_mktsegment CHAR(10) NOT NULL,
		c_comment VARCHAR(117),
		PRIMARY KEY (c_nationkey, c_custkey)
	) ENGINE=NDB`

// tpchSkewLayout is a layout of customer_nation: 1 partitions it by
// c_nationkey, more than 1 makes it a fanout table on c_nationkey with
// that fanout, 0 partitions it by the whole primary key.
type tpchSkewLayout int

const (
	tpchSkewByPK  tpchSkewLayout = 0
	tpchSkewByKey tpchSkewLayout = 1
)

func (l tpchSkewLayout) String() string {
	switch {
	case l == tpchSkewByKey:
		return "key"
	case l > tpchSkewByKey:
		return "z" + strconv.Itoa(int(l))
	}
	return "pk"
}

// describe says where the rows of a nation are.
func (l tpchSkewLayout) describe() string {
	switch {
	case l == tpchSkewByKey:
		return "partitioned by c_nationkey: a nation in one fragment"
	case l > tpchSkewByKey:
		return fmt.Sprintf("a fanout table on c_nationkey (PARTITION_HASH=1:1:%d): a nation in %d fragments", int(l), int(l))
	}
	return "partitioned by the whole primary key: a nation in every fragment"
}

// ddl is the CREATE TABLE of customer_nation in the layout.
func (l tpchSkewLayout) ddl() string {
	switch {
	case l == tpchSkewByKey:
		return tpchSkewDDL + " PARTITION BY KEY (c_nationkey)"
	case l > tpchSkewByKey:
		return tpchSkewDDL + fmt.Sprintf(` COMMENT="NDB_TABLE=PARTITION_HASH=1:1:%d"`, int(l))
	}
	return tpchSkewDDL
}

// tpchSkewDefaultLayouts are the layouts a run compares when none is
// named: key, the fanouts 2, 4, 8 ... up to the partition count, pk.
func tpchSkewDefaultLayouts(partitions int) []tpchSkewLayout {
	layouts := []tpchSkewLayout{tpchSkewByKey}
	for z := 2; z <= partitions; z *= 2 {
		layouts = append(layouts, tpchSkewLayout(z))
	}
	return append(layouts, tpchSkewByPK)
}

var tpchSkewLayoutWord = regexp.MustCompile(`^z([0-9]+)$`)

// parseTPCHSkewLayout reads key, pk or zN (z1 is key).
func parseTPCHSkewLayout(word string) (tpchSkewLayout, bool, error) {
	w := strings.ToLower(word)
	switch w {
	case "key":
		return tpchSkewByKey, true, nil
	case "pk":
		return tpchSkewByPK, true, nil
	}
	m := tpchSkewLayoutWord.FindStringSubmatch(w)
	if m == nil {
		return 0, false, nil
	}
	z, err := strconv.Atoi(m[1])
	if err != nil || z < 1 {
		return 0, true, fmt.Errorf("invalid layout %s: a fanout is z2, z4 ... (z1 is key)", word)
	}
	return tpchSkewLayout(z), true, nil
}

// tpchSkewQuery is a query of the skew benchmark.  {NATION} is a random
// nation, {SUPPKEY} a random supplier (tpchSkewResolver).
type tpchSkewQuery struct {
	Name        string
	Description string
	SQL         string
}

var tpchSkewQueries = []tpchSkewQuery{
	{
		Name:        "scan_agg",
		Description: "the kept customers of one nation, aggregated: a scan of the nation's rows",
		SQL: `SELECT COUNT(*) AS customers, SUM(c_acctbal) AS balance, MAX(c_acctbal) AS max_balance
FROM customer_nation
WHERE c_nationkey = {NATION} AND ` + tpchSkewFilter + `;`,
	},
	{
		Name:        "scan_rows",
		Description: "the kept customers of one nation, as rows: a scan of the nation's rows",
		SQL: `SELECT c_custkey, c_name, c_acctbal
FROM customer_nation
WHERE c_nationkey = {NATION} AND ` + tpchSkewFilter + `;`,
	},
	{
		Name:        "join_agg",
		Description: "the kept customers of one supplier's nation, aggregated: a pushed join from supplier",
		SQL: `SELECT COUNT(*) AS customers, SUM(c.c_acctbal) AS balance, MAX(c.c_acctbal) AS max_balance
FROM supplier AS s
JOIN customer_nation AS c ON c.c_nationkey = s.s_nationkey
WHERE s.s_suppkey = {SUPPKEY} AND ` + tpchSkewJoinFilter + `;`,
	},
	{
		Name:        "join_rows",
		Description: "the kept customers of one supplier's nation, as rows: a pushed join from supplier",
		SQL: `SELECT s.s_name, c.c_custkey, c.c_name, c.c_acctbal
FROM supplier AS s
JOIN customer_nation AS c ON c.c_nationkey = s.s_nationkey
WHERE s.s_suppkey = {SUPPKEY} AND ` + tpchSkewJoinFilter + `;`,
	},
}

// findTPCHSkewQuery finds a query of tpchSkewQueries by name.
func findTPCHSkewQuery(name string) *tpchSkewQuery {
	for i := range tpchSkewQueries {
		if strings.EqualFold(tpchSkewQueries[i].Name, name) {
			return &tpchSkewQueries[i]
		}
	}
	return nil
}

var tpchSkewPlaceholder = regexp.MustCompile(`\{NATION\}|\{SUPPKEY\}`)

// tpchSkewResolver renders {NATION} as a random nation and {SUPPKEY} as a
// random supplier of 1 to maxKey (MAX(s_suppkey), KeySQL).
func tpchSkewResolver(sql string, rng *rand.Rand, maxKey int) string {
	if maxKey < 1 {
		maxKey = 1
	}
	return tpchSkewPlaceholder.ReplaceAllStringFunc(sql, func(m string) string {
		if m == "{NATION}" {
			return strconv.Itoa(rng.Intn(tpchNationCount))
		}
		return strconv.Itoa(rng.Intn(maxKey) + 1)
	})
}

// benchEntry is the query in a layout as an entry the .bench_ronsql /
// .bench_sql runners take.  In a fanout layout the RonSQL EXPLAIN must
// show the pruning of the scan of customer_nation (a plan pin).
func (q *tpchSkewQuery) benchEntry(layout tpchSkewLayout) *RonSQLBenchQuery {
	entry := &RonSQLBenchQuery{
		Name:        "tpch_skew_" + q.Name + "_" + layout.String(),
		Category:    benchCatTPCHSkew,
		Description: fmt.Sprintf("%s; customer_nation %s", q.Description, layout.describe()),
		Database:    tpchDatabase,
		SQL:         q.SQL,
		RandKey:     true,
		KeySQL:      "SELECT MAX(s_suppkey) FROM " + tpchDatabase + ".supplier",
		KeyDefault:  tpchSupplierBase,
		Resolver:    tpchSkewResolver,
		QuietSQL:    true,
	}
	if layout > tpchSkewByKey {
		entry.PlanPins = []string{fmt.Sprintf("Pruning: fanout interval of %d fragments on (c_nationkey)", int(layout))}
	}
	return entry
}

// tpchSkewArgs takes the layouts and the query names out of the arguments
// of .bench_tpch skew and returns the others, for parseTPCHRunOpts.
func tpchSkewArgs(args []string) (layouts []tpchSkewLayout, queries []*tpchSkewQuery, rest []string, err error) {
	seenLayout := map[tpchSkewLayout]bool{}
	seenQuery := map[string]bool{}
	for _, a := range args {
		layout, isLayout, err := parseTPCHSkewLayout(a)
		if err != nil {
			return nil, nil, nil, err
		}
		if isLayout {
			if !seenLayout[layout] {
				seenLayout[layout] = true
				layouts = append(layouts, layout)
			}
			continue
		}
		if q := findTPCHSkewQuery(a); q != nil {
			if !seenQuery[q.Name] {
				seenQuery[q.Name] = true
				queries = append(queries, q)
			}
			continue
		}
		rest = append(rest, a)
	}
	return layouts, queries, rest, nil
}

// tpchCountNumbers counts the arguments that are numbers (threads and
// requests).
func tpchCountNumbers(args []string) int {
	n := 0
	for _, a := range args {
		if _, err := strconv.Atoi(a); err == nil {
			n++
		}
	}
	return n
}

// tpchSkewInt reads the one integer of a query's first row.
func (s *Shell) tpchSkewInt(sql string) (int64, error) {
	_, rows, _, err := s.mysqlClient.Query(sql)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 || len(rows[0]) == 0 || rows[0][0] == nil {
		return 0, nil
	}
	return strconv.ParseInt(tpchCellString(rows[0][0]), 10, 64)
}

// tpchSkewLoad creates customer_nation again in the layout and copies
// customer into it.
func (s *Shell) tpchSkewLoad(layout tpchSkewLayout, maxCustKey int64) (int64, error) {
	if _, _, err := s.mysqlClient.Execute("DROP TABLE IF EXISTS " + tpchDatabase + "." + tpchSkewTable); err != nil {
		return 0, fmt.Errorf("failed to drop %s: %w", tpchSkewTable, err)
	}
	if _, _, err := s.mysqlClient.Execute(layout.ddl()); err != nil {
		return 0, fmt.Errorf("failed to create %s %s: %w", tpchSkewTable, layout, err)
	}
	var copied int64
	for lo := int64(0); lo < maxCustKey; lo += tpchSkewCopyChunk {
		n, _, err := s.mysqlClient.Execute(fmt.Sprintf(
			"INSERT INTO %s.%s (%s) SELECT %s FROM %s.customer WHERE c_custkey > %d AND c_custkey <= %d",
			tpchDatabase, tpchSkewTable, tpchSkewColumns, tpchSkewColumns, tpchDatabase, lo, lo+tpchSkewCopyChunk))
		if err != nil {
			return copied, fmt.Errorf("failed to copy customer into %s: %w", tpchSkewTable, err)
		}
		copied += n
	}
	return copied, nil
}

// tpchSkewResult is one line of the summary: one query in one layout.
type tpchSkewResult struct {
	query  *tpchSkewQuery
	layout tpchSkewLayout
	tpchSides
}

// tpchSkewVsKey renders the average latency of the key layout over that of
// this run (2.00x: twice as fast), "-" when either is missing.
func tpchSkewVsKey(stats, key *benchRunStats, err, keyErr error) string {
	if !tpchSideOK(stats, err) || !tpchSideOK(key, keyErr) || stats.Avg <= 0 {
		return "-"
	}
	return fmt.Sprintf("%.2fx", float64(key.Avg)/float64(stats.Avg))
}

// tpchPrintSkewSummary prints one table: each query in each layout.
func tpchPrintSkewSummary(results []tpchSkewResult, o tpchRunOpts, heading []string) {
	if len(results) == 0 {
		return
	}
	fmt.Println()
	fmt.Println(ui.Info(fmt.Sprintf("TPC-H skew: the customers of one nation (%d threads x %d requests, average and p95 latency)",
		o.threads, o.requests)))
	for _, line := range heading {
		fmt.Println(ui.Info(line))
	}
	if o.mysql {
		fmt.Println(ui.Info(tpchJoinAggNote(o.mysqlSession)))
	}
	fmt.Println(ui.Info("layouts: key = partitioned by c_nationkey (a nation in one fragment), zN = fanout N " +
		"(PARTITION_HASH=1:1:N, a nation in N fragments), pk = partitioned by the whole primary key (a nation in every fragment)"))
	fmt.Println(ui.Info("frags: the fragment scans the pushed joins started per request (DBSPJ, ndbinfo.counters); " +
		"vs key: the average latency of the key layout over this one (above 1.00x: faster)"))
	fmt.Println()
	key := map[string]*tpchSkewResult{}
	for i := range results {
		if results[i].layout == tpchSkewByKey {
			key[results[i].query.Name] = &results[i]
		}
	}
	format := "  %-9s %-6s %12s %12s %7s %7s %12s %12s %7s %7s  %s\n"
	fmt.Printf(format, "query", "layout", "RonSQL avg", "RonSQL p95", "frags", "vs key",
		"MySQL avg", "MySQL p95", "frags", "vs key", "rows R/M")
	for _, q := range tpchSkewQueries {
		for _, r := range results {
			if r.query.Name != q.Name {
				continue
			}
			ronAvg, ronP95 := tpchSideColumns(r.ronsql, r.ronsqlErr, o.ronsql)
			myAvg, myP95 := tpchSideColumns(r.mysql, r.mysqlErr, o.mysql)
			ronVs, myVs := "-", "-"
			if k := key[q.Name]; k != nil {
				ronVs = tpchSkewVsKey(r.ronsql, k.ronsql, r.ronsqlErr, k.ronsqlErr)
				myVs = tpchSkewVsKey(r.mysql, k.mysql, r.mysqlErr, k.mysqlErr)
			}
			rows := "-"
			ronOK := o.ronsql && tpchSideOK(r.ronsql, r.ronsqlErr)
			myOK := o.mysql && tpchSideOK(r.mysql, r.mysqlErr)
			switch {
			case ronOK && myOK:
				rows = fmt.Sprintf("%d/%d", r.ronsql.WarmupRows, r.mysql.WarmupRows)
			case ronOK:
				rows = fmt.Sprintf("%d/-", r.ronsql.WarmupRows)
			case myOK:
				rows = fmt.Sprintf("-/%d", r.mysql.WarmupRows)
			}
			fmt.Printf(format, q.Name, r.layout, ronAvg, ronP95,
				tpchFragColumn(r.ronsqlSPJ, r.ronsql, r.ronsqlErr, o.ronsql), ronVs,
				myAvg, myP95, tpchFragColumn(r.mysqlSPJ, r.mysql, r.mysqlErr, o.mysql), myVs, rows)
		}
	}
	for _, r := range results {
		if r.ronsqlErr != nil {
			fmt.Printf("  %s %s on RonSQL: %s\n", r.query.Name, r.layout, firstLine(r.ronsqlErr.Error()))
		}
		if r.mysqlErr != nil {
			fmt.Printf("  %s %s on MySQL: %s\n", r.query.Name, r.layout, firstLine(r.mysqlErr.Error()))
		}
	}
	fmt.Println()
}

// tpchBenchSkew implements .bench_tpch skew [layout ...] [query ...] [T]
// [N] [engine]: for each layout, customer_nation is created again and
// filled from customer, then each query runs on the selected engines.
func (s *Shell) tpchBenchSkew(args []string) error {
	layouts, queries, rest, err := tpchSkewArgs(args)
	if err != nil {
		return err
	}
	// skew is about NDB tables only
	if s.mysqlIsClassical() {
		return fmt.Errorf("skew compares the layouts of an NDB table (a nation in one, in some or in every partition), " +
			"and the MySQL server has no NDB storage engine")
	}
	if engine := s.tpchOtherEngine(); engine != "" {
		return fmt.Errorf("skew joins its NDB table with tpch.supplier in the data nodes, and the tpch tables are %s tables: "+
			"load them as NDB tables first (.drop_tpch, then .load_tpch)", engine)
	}
	o, err := s.parseTPCHRunOpts(rest, false)
	if err != nil {
		return err
	}
	if len(o.queries) > 0 {
		return fmt.Errorf("skew runs its own queries (%s), not the TPC-H ones", tpchSkewQueryNames())
	}
	if tpchCountNumbers(rest) < 2 {
		o.requests = tpchSkewDefaultRequests
	}
	if s.mysqlClient == nil {
		return fmt.Errorf("MySQL not connected. skew copies tpch.customer through it.")
	}
	if len(queries) == 0 {
		for i := range tpchSkewQueries {
			queries = append(queries, &tpchSkewQueries[i])
		}
	}
	partitions, partErr := s.tpchPartitionCount("region")
	if len(layouts) == 0 {
		if partErr != nil {
			return fmt.Errorf("could not read the partition count of tpch.region (%v): name the layouts (key, z2, z4 ..., pk)", partErr)
		}
		layouts = tpchSkewDefaultLayouts(partitions)
	}
	maxCustKey, err := s.tpchSkewInt("SELECT MAX(c_custkey) FROM " + tpchDatabase + ".customer")
	if err != nil || maxCustKey <= 0 {
		return fmt.Errorf("tpch.customer is empty or missing (%v): run .load_tpch first", err)
	}
	nationRows, _ := s.tpchSkewInt("SELECT COUNT(*) FROM " + tpchDatabase + ".customer WHERE c_nationkey = 0")
	keptRows, _ := s.tpchSkewInt("SELECT COUNT(*) FROM " + tpchDatabase + ".customer WHERE c_nationkey = 0 AND " + tpchSkewFilter)
	heading := []string{fmt.Sprintf("A nation has about %d customers (nation 0: %d), %d of them kept by the filter "+
		"(%s); a request reads the customers of one nation", (maxCustKey+int64(tpchNationCount)/2)/int64(tpchNationCount),
		nationRows, keptRows, tpchSkewFilter)}
	if partErr == nil {
		heading = append(heading, fmt.Sprintf("A table has %d partitions (tpch.region)", partitions))
	}

	var results []tpchSkewResult
	failures := 0
	loaded := ""
	for _, layout := range layouts {
		if partErr == nil && int(layout) > partitions {
			fmt.Println(ui.Warning(fmt.Sprintf("Skipping %s: a fanout of %d is larger than the %d partitions of a table",
				layout, int(layout), partitions)))
			continue
		}
		fmt.Println()
		fmt.Println(ui.Info(fmt.Sprintf("Layout %s: customer_nation %s", layout, layout.describe())))
		start := time.Now()
		copied, err := s.tpchSkewLoad(layout, maxCustKey)
		if err != nil {
			fmt.Println(ui.Error(err.Error()))
			failures++
			loaded = ""
			continue
		}
		fmt.Println(ui.Info(fmt.Sprintf("   Created and filled from customer: %d rows in %v",
			copied, time.Since(start).Round(time.Millisecond))))
		loaded = layout.String()
		for _, q := range queries {
			if o.showSQL {
				fmt.Println()
				fmt.Println(strings.TrimSpace(q.SQL))
			}
			res := tpchSkewResult{query: q, layout: layout}
			res.tpchSides = s.tpchRunSides(q.benchEntry(layout), o.ronsql, o)
			if res.ronsqlErr != nil {
				failures++
			}
			if res.mysqlErr != nil {
				failures++
			}
			results = append(results, res)
		}
	}
	tpchPrintSkewSummary(results, o, heading)
	if loaded != "" {
		fmt.Println(ui.Info(fmt.Sprintf("tpch.%s stays in the last layout, %s", tpchSkewTable, loaded)))
	}
	if failures > 0 {
		return fmt.Errorf("%d skew runs failed", failures)
	}
	return nil
}

// tpchSkewCompletions are the words .bench_tpch skew takes besides the
// numbers.
func tpchSkewCompletions() []readline.PrefixCompleterInterface {
	items := []readline.PrefixCompleterInterface{
		readline.PcItem("key"), readline.PcItem("z2"), readline.PcItem("z4"), readline.PcItem("z8"),
		readline.PcItem("pk"), readline.PcItem(tpchShowFlag)}
	for _, q := range tpchSkewQueries {
		items = append(items, readline.PcItem(q.Name))
	}
	return items
}

// tpchSkewQueryNames lists the names of the skew queries.
func tpchSkewQueryNames() string {
	names := make([]string, 0, len(tpchSkewQueries))
	for _, q := range tpchSkewQueries {
		names = append(names, q.Name)
	}
	return strings.Join(names, ", ")
}
