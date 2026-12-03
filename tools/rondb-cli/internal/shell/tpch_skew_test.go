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

import (
	"math/rand"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// customer_nation is customer keyed by its nation first, in each layout.
func TestTPCHSkewLayouts(t *testing.T) {
	// the column definitions of a DDL, in its order
	columnLine := regexp.MustCompile(`(?m)^\s*(c_[a-z]+) (.*),$`)
	columns := func(ddl string) []string {
		var lines []string
		for _, m := range columnLine.FindAllStringSubmatch(ddl, -1) {
			lines = append(lines, m[1]+" "+m[2])
		}
		return lines
	}
	sorted := func(lines []string) string {
		s := append([]string(nil), lines...)
		sort.Strings(s)
		return strings.Join(s, "; ")
	}
	skew := columns(tpchSkewDDL)
	if got, want := sorted(skew), sorted(columns(tpchTableDDL["customer"])); got != want || got == "" {
		t.Errorf("the columns of customer_nation:\n %s\nare not those of customer:\n %s", got, want)
	}
	var names []string
	for _, line := range skew {
		names = append(names, strings.Fields(line)[0])
	}
	if got := strings.Join(names, ", "); got != tpchSkewColumns {
		t.Errorf("tpchSkewColumns %q, the columns of customer_nation are %q", tpchSkewColumns, got)
	}
	if !strings.Contains(tpchSkewDDL, "PRIMARY KEY (c_nationkey, c_custkey)") {
		t.Error("customer_nation is not keyed by (c_nationkey, c_custkey)")
	}
	// NDB orders the primary-key columns by their position in the table,
	// and PARTITION_HASH=1:1:N takes the first as the base key: the key
	// columns must come first, in key order.
	if len(names) < 2 || names[0] != "c_nationkey" || names[1] != "c_custkey" {
		t.Errorf("the columns of customer_nation start %v, want c_nationkey, c_custkey", names)
	}
	for _, c := range []struct {
		layout tpchSkewLayout
		name   string
		suffix string
	}{
		{tpchSkewByKey, "key", "ENGINE=NDB PARTITION BY KEY (c_nationkey)"},
		{4, "z4", `ENGINE=NDB COMMENT="NDB_TABLE=PARTITION_HASH=1:1:4"`},
		{tpchSkewByPK, "pk", "ENGINE=NDB"},
	} {
		if got := c.layout.String(); got != c.name {
			t.Errorf("layout %d is named %q, want %q", int(c.layout), got, c.name)
		}
		if ddl := c.layout.ddl(); !strings.HasSuffix(ddl, c.suffix) {
			t.Errorf("the DDL of layout %s ends %q, want %q", c.name, ddl[len(ddl)-40:], c.suffix)
		}
		if parsed, ok, err := parseTPCHSkewLayout(strings.ToUpper(c.name)); !ok || err != nil || parsed != c.layout {
			t.Errorf("%s reads as %v %v %v", c.name, parsed, ok, err)
		}
	}
	if l, ok, err := parseTPCHSkewLayout("z1"); !ok || err != nil || l != tpchSkewByKey {
		t.Errorf("z1 reads as %v %v %v, want key", l, ok, err)
	}
	if _, ok, err := parseTPCHSkewLayout("z0"); !ok || err == nil {
		t.Error("z0 must be a layout word that fails")
	}
	for _, word := range []string{"zz", "z", "4", "scan_agg", "ronsql"} {
		if _, ok, err := parseTPCHSkewLayout(word); ok || err != nil {
			t.Errorf("%q reads as a layout", word)
		}
	}
	layoutNames := func(layouts []tpchSkewLayout) string {
		var parts []string
		for _, l := range layouts {
			parts = append(parts, l.String())
		}
		return strings.Join(parts, " ")
	}
	for partitions, want := range map[int]string{
		1: "key pk", 2: "key z2 pk", 4: "key z2 z4 pk", 6: "key z2 z4 pk", 16: "key z2 z4 z8 z16 pk",
	} {
		if got := layoutNames(tpchSkewDefaultLayouts(partitions)); got != want {
			t.Errorf("default layouts of %d partitions: %q, want %q", partitions, got, want)
		}
	}
}

// The arguments: layouts and queries anywhere, the rest for
// parseTPCHRunOpts.
func TestTPCHSkewArgs(t *testing.T) {
	layouts, queries, rest, err := tpchSkewArgs([]string{"z4", "8", "join_rows", "KEY", "z4", "200", "ronsql", "SCAN_AGG"})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, l := range layouts {
		got = append(got, l.String())
	}
	for _, q := range queries {
		got = append(got, q.Name)
	}
	if s := strings.Join(got, " ") + " | " + strings.Join(rest, " "); s != "z4 key join_rows scan_agg | 8 200 ronsql" {
		t.Errorf("skew arguments: %q", s)
	}
	if _, _, _, err := tpchSkewArgs([]string{"z0"}); err == nil {
		t.Error("z0 must fail")
	}
	if n := tpchCountNumbers([]string{"8", "ronsql", "200", "z4"}); n != 2 {
		t.Errorf("numbers: %d, want 2", n)
	}
}

// The queries read customer_nation by one nation, filtered; their entries
// pin the fanout pruning in a fanout layout only.
func TestTPCHSkewQueries(t *testing.T) {
	if tpchSkewJoinFilter != strings.NewReplacer("c_mktsegment", "c.c_mktsegment", "c_acctbal", "c.c_acctbal").Replace(tpchSkewFilter) {
		t.Errorf("the join filter %q is not the filter %q on c", tpchSkewJoinFilter, tpchSkewFilter)
	}
	for _, q := range tpchSkewQueries {
		if !strings.Contains(q.SQL, "FROM customer_nation") && !strings.Contains(q.SQL, "JOIN customer_nation AS c ON c.c_nationkey = s.s_nationkey") {
			t.Errorf("%s does not read customer_nation by nation", q.Name)
		}
		if !strings.Contains(q.SQL, "c_nationkey = {NATION}") && !strings.Contains(q.SQL, "s.s_suppkey = {SUPPKEY}") {
			t.Errorf("%s has no placeholder for its nation", q.Name)
		}
		if !strings.HasSuffix(q.SQL, tpchSkewFilter+";") && !strings.HasSuffix(q.SQL, tpchSkewJoinFilter+";") {
			t.Errorf("%s does not end with the filter and a semicolon", q.Name)
		}
		if findTPCHSkewQuery(strings.ToUpper(q.Name)) == nil {
			t.Errorf("%s is not found by name", q.Name)
		}
		key := q.benchEntry(tpchSkewByKey)
		fanout := q.benchEntry(8)
		pk := q.benchEntry(tpchSkewByPK)
		if len(key.PlanPins) != 0 || len(pk.PlanPins) != 0 {
			t.Errorf("%s pins a plan in the key or pk layout", q.Name)
		}
		if len(fanout.PlanPins) != 1 || fanout.PlanPins[0] != "Pruning: fanout interval of 8 fragments on (c_nationkey)" {
			t.Errorf("%s in z8 pins %q", q.Name, fanout.PlanPins)
		}
		if fanout.Name != "tpch_skew_"+q.Name+"_z8" || fanout.Database != tpchDatabase || !fanout.RandKey || fanout.Resolver == nil {
			t.Errorf("%s in z8: entry %+v", q.Name, fanout)
		}
	}
	if findTPCHSkewQuery("q5") != nil {
		t.Error("q5 is not a skew query")
	}
	// the placeholders: a nation of 0 to 24, a supplier of 1 to maxKey
	rng := rand.New(rand.NewSource(7))
	nation := regexp.MustCompile(`c_nationkey = ([0-9]+) AND`)
	supplier := regexp.MustCompile(`s_suppkey = ([0-9]+) AND`)
	for i := 0; i < 200; i++ {
		sql := tpchSkewResolver(tpchSkewQueries[0].SQL+" "+tpchSkewQueries[2].SQL, rng, 40)
		if strings.Contains(sql, "{") {
			t.Fatalf("a placeholder is left: %s", sql)
		}
		n, _ := strconv.Atoi(nation.FindStringSubmatch(sql)[1])
		k, _ := strconv.Atoi(supplier.FindStringSubmatch(sql)[1])
		if n < 0 || n >= tpchNationCount || k < 1 || k > 40 {
			t.Fatalf("nation %d, supplier %d out of range", n, k)
		}
	}
	if sql := tpchSkewResolver("s_suppkey = {SUPPKEY}", rng, 0); sql != "s_suppkey = 1" {
		t.Errorf("no suppliers known: %q", sql)
	}
}

// The latency against the key layout.
func TestTPCHSkewVsKey(t *testing.T) {
	key := &benchRunStats{Requests: 10, Avg: 4 * time.Millisecond}
	fast := &benchRunStats{Requests: 10, Avg: time.Millisecond}
	if got := tpchSkewVsKey(fast, key, nil, nil); got != "4.00x" {
		t.Errorf("vs key: %q, want 4.00x", got)
	}
	if got := tpchSkewVsKey(key, key, nil, nil); got != "1.00x" {
		t.Errorf("key vs key: %q, want 1.00x", got)
	}
	if got := tpchSkewVsKey(fast, nil, nil, nil); got != "-" {
		t.Errorf("without a key run: %q, want -", got)
	}
	if got := tpchSkewVsKey(fast, key, errTestCounters, nil); got != "-" {
		t.Errorf("a failed run: %q, want -", got)
	}
}
